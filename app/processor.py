"""The atomic Redis apply, and the periodic PostgreSQL flush.

`Processor.apply()` runs one event through a single Lua script, so ordering,
de-duplication, card counting and the status transition all happen inside one
atomic Redis operation. `Flusher` copies the dirty matches to PostgreSQL about
once a second per match.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any, Optional

import orjson

from .store import (
    DIRTY_KEY,
    events_key,
    flushed_key,
    seen_key,
    state_key,
    utcnow,
)
from .validation import ApiError

log = logging.getLogger(__name__)

# KEYS[1] match state hash
# KEYS[2] match event list
# KEYS[3] seen event ids (event_id -> seq)
# KEYS[4] dirty match set (for the PostgreSQL flush)
# ARGV[1] event JSON, ARGV[2] requested seq (0 = assign), ARGV[3] event list cap,
# ARGV[4] ttl seconds, ARGV[5] now (ISO-8601), ARGV[6] match_id
#
# Returns, for every path, a flat array whose first element is the outcome:
#   -1                      match key missing (restore from PostgreSQL, then retry)
#   -2, requested, last_seq explicit seq is not newer than the last applied one
#    0, dup_seq, last_seq, status_seq                 duplicate event_id
#    1, seq, status_seq, home, away, home_y, away_y,
#       home_r, away_r, status, period, event_count   applied
APPLY_LUA = r"""
local state = KEYS[1]
if redis.call('EXISTS', state) == 0 then
  return {-1}
end

local event = cjson.decode(ARGV[1])
local event_id = event['event_id']
local last_seq = tonumber(redis.call('HGET', state, 'last_seq')) or 0
local status_seq = tonumber(redis.call('HGET', state, 'status_seq')) or 0
local requested = tonumber(ARGV[2]) or 0

-- 1. de-duplication: an event_id is applied at most once per match
if redis.call('HSETNX', KEYS[3], event_id, 0) == 0 then
  local duplicate_seq = tonumber(redis.call('HGET', KEYS[3], event_id)) or 0
  return {0, duplicate_seq, last_seq, status_seq}
end

-- 2. ordering: an explicit seq that is not newer than the last applied one is rejected
if requested > 0 and requested <= last_seq then
  redis.call('HDEL', KEYS[3], event_id)
  return {-2, requested, last_seq}
end

-- 3. assign the next seq in arrival order when the client omitted it
local seq = requested
if seq <= 0 then
  seq = last_seq + 1
end

local event_type = event['type']
local team = event['team']
local reason = event['reason']

-- 4. counters
if event_type == 'GOAL' or event_type == 'PENALTY_GOAL' then
  if team == 'home' then
    redis.call('HINCRBY', state, 'home_score', 1)
  elseif team == 'away' then
    redis.call('HINCRBY', state, 'away_score', 1)
  end
elseif event_type == 'OWN_GOAL' then
  if team == 'home' then
    redis.call('HINCRBY', state, 'away_score', 1)
  elseif team == 'away' then
    redis.call('HINCRBY', state, 'home_score', 1)
  end
elseif event_type == 'YELLOW_CARD' then
  if team == 'home' then
    redis.call('HINCRBY', state, 'home_yellow', 1)
  elseif team == 'away' then
    redis.call('HINCRBY', state, 'away_yellow', 1)
  end
elseif event_type == 'RED_CARD' then
  if team == 'home' then
    redis.call('HINCRBY', state, 'home_red', 1)
  elseif team == 'away' then
    redis.call('HINCRBY', state, 'away_red', 1)
  end
  -- a second yellow is both a yellow and a red
  if reason == 'SECOND_YELLOW' then
    if team == 'home' then
      redis.call('HINCRBY', state, 'home_yellow', 1)
    elseif team == 'away' then
      redis.call('HINCRBY', state, 'away_yellow', 1)
    end
  end
end

-- 5. status transition, counted by status_seq
local new_status = nil
if event_type == 'KICKOFF' then
  new_status = 'LIVE'
elseif event_type == 'HALF_TIME' then
  new_status = 'HALF_TIME'
elseif event_type == 'FULL_TIME' then
  new_status = 'FULL_TIME'
elseif event_type == 'ABANDONED' then
  new_status = 'ABANDONED'
end

local current_status = redis.call('HGET', state, 'status')
if new_status ~= nil and new_status ~= current_status then
  redis.call('HSET', state, 'status', new_status)
  status_seq = status_seq + 1
  redis.call('HSET', state, 'status_seq', status_seq)
  if new_status == 'LIVE' then
    redis.call('HSET', state, 'period', 1)
  elseif new_status == 'HALF_TIME' then
    redis.call('HSET', state, 'period', 2)
  elseif new_status == 'FULL_TIME' then
    redis.call('HSET', state, 'period', 3)
  end
end

-- 6. write the event, the sequence bookkeeping and the TTLs
event['seq'] = seq
event['applied_at'] = ARGV[5]
redis.call('RPUSH', KEYS[2], cjson.encode(event))
redis.call('LTRIM', KEYS[2], -tonumber(ARGV[3]), -1)
redis.call('HSET', KEYS[3], event_id, seq)
redis.call('HSET', state, 'last_seq', seq)
redis.call('HSET', state, 'event_count', (tonumber(redis.call('HGET', state, 'event_count')) or 0) + 1)
redis.call('HSET', state, 'updated_at', ARGV[5])
redis.call('EXPIRE', state, tonumber(ARGV[4]))
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[4]))
redis.call('EXPIRE', KEYS[3], tonumber(ARGV[4]))
redis.call('SADD', KEYS[4], ARGV[6])

return {
  1,
  seq,
  status_seq,
  tonumber(redis.call('HGET', state, 'home_score')) or 0,
  tonumber(redis.call('HGET', state, 'away_score')) or 0,
  tonumber(redis.call('HGET', state, 'home_yellow')) or 0,
  tonumber(redis.call('HGET', state, 'away_yellow')) or 0,
  tonumber(redis.call('HGET', state, 'home_red')) or 0,
  tonumber(redis.call('HGET', state, 'away_red')) or 0,
  redis.call('HGET', state, 'status'),
  tonumber(redis.call('HGET', state, 'period')) or 0,
  tonumber(redis.call('HGET', state, 'event_count')) or 0
}
"""


@dataclass
class ApplyResult:
    """Outcome of one applied (or ignored) event."""

    applied: bool
    duplicate: bool
    seq: int
    status_seq: int = 0
    status: Optional[str] = None
    period: int = 0
    event_count: int = 0
    counters: dict[str, int] = field(default_factory=dict)


def _int(value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, (bytes, bytearray)):
        value = value.decode()
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _text(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        return value.decode()
    return str(value)


class Processor:
    """Applies events to Redis and owns the flush cadence."""

    def __init__(self, redis, settings, store) -> None:
        self.redis = redis
        self.settings = settings
        self.store = store

    async def apply(self, event: dict) -> ApplyResult:
        match_id = event["match_id"]
        body = {key: value for key, value in event.items() if key != "match_id" and value is not None}
        payload = orjson.dumps(body).decode()
        keys = [state_key(match_id), events_key(match_id), seen_key(match_id), DIRTY_KEY]

        raw = await self.redis.eval(
            APPLY_LUA,
            len(keys),
            *keys,
            payload,
            _int(event.get("seq")),
            self.settings.events_cap,
            self.settings.match_ttl_seconds,
            utcnow(),
            match_id,
        )
        if not raw:
            raise ApiError("INTERNAL_ERROR", message="empty reply from the apply script")

        code = _int(raw[0])

        if code == -1:
            raise ApiError("MATCH_NOT_FOUND", details={"match_id": match_id})

        if code == -2:
            raise ApiError(
                "STALE_EVENT",
                details={"seq": _int(raw[1]), "last_seq": _int(raw[2]), "match_id": match_id},
            )

        if code == 0:
            return ApplyResult(
                applied=False,
                duplicate=True,
                seq=_int(raw[1]),
                status_seq=_int(raw[3]) if len(raw) > 3 else 0,
            )

        return ApplyResult(
            applied=True,
            duplicate=False,
            seq=_int(raw[1]),
            status_seq=_int(raw[2]),
            counters={
                "home_score": _int(raw[3]),
                "away_score": _int(raw[4]),
                "home_yellow": _int(raw[5]),
                "away_yellow": _int(raw[6]),
                "home_red": _int(raw[7]),
                "away_red": _int(raw[8]),
            },
            status=_text(raw[9]),
            period=_int(raw[10]),
            event_count=_int(raw[11]),
        )


class Flusher:
    """Copies dirty matches and their new events to PostgreSQL."""

    def __init__(self, settings, redis, store) -> None:
        self.settings = settings
        self.redis = redis
        self.store = store

    async def flush_once(self) -> int:
        if self.store.pg is None:
            return 0
        members = await self.redis.smembers(DIRTY_KEY)
        match_ids = sorted(_text(member) for member in members)
        flushed = 0
        for match_id in match_ids:
            # take ownership of the dirty flag first, so a concurrent update is not lost
            if not await self.redis.srem(DIRTY_KEY, match_id):
                continue
            try:
                state = await self.store.get_match(match_id)
                if state is None:
                    continue
                await self.store.persist_state(state)

                last_flushed = _int(await self.redis.get(flushed_key(match_id)))
                events = await self.store.get_events(
                    match_id, since_seq=last_flushed, limit=self.settings.flush_batch
                )
                if events:
                    await self.store.persist_events(match_id, events)
                    await self.redis.set(
                        flushed_key(match_id),
                        max(_int(event.get("seq")) for event in events),
                        ex=self.settings.match_ttl_seconds,
                    )
                flushed += 1
            except Exception:  # pragma: no cover - keep the loop alive
                log.exception("flush failed for %s", match_id)
                await self.redis.sadd(DIRTY_KEY, match_id)
        return flushed

    async def run(self) -> None:
        log.info("flush loop started (every %ss)", self.settings.flush_interval_seconds)
        while True:
            await asyncio.sleep(self.settings.flush_interval_seconds)
            try:
                await self.flush_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # pragma: no cover
                log.exception("flush loop error")
