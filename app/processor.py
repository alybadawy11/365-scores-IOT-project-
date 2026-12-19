"""Applying one event, atomically, and flushing state to PostgreSQL.

The whole state transition for an event happens inside one Lua script, so the
``seq`` comparison and the write cannot race (contract: "Apply an event in one
atomic step (Lua script or MULTI)").

Rules implemented here:

1. ``score`` + ``minute`` are replaced only when ``seq`` is higher than the last
   applied one; ``status`` does the same with its own ``status_seq``.
2. A repeated ``event_id`` is ignored, so card counters never double-count.
3. Cards are counted from timeline events, so a card that arrives late is still
   counted even though its ``seq`` no longer wins.
"""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from .errors import ApiError
from .validation import TIMELINE_EVENT_TYPES, now_iso

log = logging.getLogger("app.processor")

SEQ_PLACEHOLDER = "@@SEQ@@"
EID_PLACEHOLDER = "@@EID@@"

# KEYS[1] match hash, KEYS[2] events zset, KEYS[3] seen set, KEYS[4] matches:live
# ARGV[1] match_id, [2] type, [3] seq ('' = arrival order), [4] score, [5] minute,
#      [6] team, [7] event_id ('' = derive), [8] timeline payload, [9] reason,
#      [10] now, [11] finished ttl
APPLY_LUA = """
local hash = KEYS[1]
local evkey = KEYS[2]
local seenkey = KEYS[3]
local livekey = KEYS[4]

local mid = ARGV[1]
local etype = ARGV[2]
local score = ARGV[4]
local minute = ARGV[5]
local team = ARGV[6]
local event_id = ARGV[7]
local payload = ARGV[8]
local reason = ARGV[9]
local now = ARGV[10]
local ttl = tonumber(ARGV[11]) or 0

if redis.call('EXISTS', hash) == 0 then
  return {-1, 0, 0, 0, 0, '', 0}
end

local last_seq = tonumber(redis.call('HGET', hash, 'last_seq') or '0') or 0
local status_seq = tonumber(redis.call('HGET', hash, 'status_seq') or '0') or 0
local seq = tonumber(ARGV[3])
if seq == nil then
  -- seq omitted: the server uses arrival order
  seq = math.max(last_seq, status_seq) + 1
end

local applied = 0
local stale = 0
local duplicate = 0
local added = 0
local behind = 0

-- rule 1a: score + minute
if etype == 'GOAL' or etype == 'SCORE_UPDATE' then
  if seq > last_seq then
    redis.call('HSET', hash, 'score', score, 'minute', minute, 'last_seq', seq)
    last_seq = seq
    applied = 1
  else
    stale = 1
    behind = 1
  end
end

-- rule 1b: status, with its own last seq
if etype == 'KICKOFF' or etype == 'HALF_TIME' or etype == 'SECOND_HALF' or etype == 'FULL_TIME' then
  if seq > status_seq then
    local new_status = 'LIVE'
    if etype == 'HALF_TIME' then
      new_status = 'HALF_TIME'
    elseif etype == 'FULL_TIME' then
      new_status = 'FINISHED'
    end
    redis.call('HSET', hash, 'status', new_status, 'status_seq', seq)
    status_seq = seq
    applied = 1
    if new_status == 'LIVE' or new_status == 'HALF_TIME' then
      redis.call('SADD', livekey, mid)
    else
      redis.call('SREM', livekey, mid)
    end
  else
    stale = 1
    behind = 1
  end
end

-- a card carries no seq-ordered field, so it counts as late when it arrives
-- behind the match position; it is still counted (rule 3)
if etype ~= 'GOAL' and etype ~= 'SCORE_UPDATE' and etype ~= 'KICKOFF'
   and etype ~= 'HALF_TIME' and etype ~= 'SECOND_HALF' and etype ~= 'FULL_TIME' then
  if seq <= last_seq then
    behind = 1
  end
end

-- rules 2 and 3: timeline + cards, everything except SCORE_UPDATE
if etype ~= 'SCORE_UPDATE' then
  if event_id == '' then
    event_id = 'srv-' .. mid .. '-' .. tostring(seq)
  end
  added = redis.call('SADD', seenkey, event_id)
  if added == 1 then
    -- seq stays a JSON number, event_id a JSON string
    payload = string.gsub(payload, '"seq":"@@SEQ@@"', function() return '"seq":' .. string.format('%d', seq) end)
    payload = string.gsub(payload, '@@EID@@', function() return event_id end)
    redis.call('ZADD', evkey, seq, payload)
    if etype == 'YELLOW_CARD' then
      if team == 'home' then
        redis.call('HINCRBY', hash, 'yh', 1)
      else
        redis.call('HINCRBY', hash, 'ya', 1)
      end
    elseif etype == 'RED_CARD' then
      if team == 'home' then
        redis.call('HINCRBY', hash, 'rh', 1)
      else
        redis.call('HINCRBY', hash, 'ra', 1)
      end
      if reason == 'SECOND_YELLOW' then
        -- a second yellow is one more yellow and one red
        if team == 'home' then
          redis.call('HINCRBY', hash, 'yh', 1)
        else
          redis.call('HINCRBY', hash, 'ya', 1)
        end
      end
    end
  else
    duplicate = 1
  end
end

if applied == 1 or added == 1 then
  redis.call('HSET', hash, 'updated_at', now)
end

local status = redis.call('HGET', hash, 'status')
if status == 'FINISHED' and ttl > 0 then
  redis.call('EXPIRE', hash, ttl)
  redis.call('EXPIRE', evkey, ttl)
  redis.call('EXPIRE', seenkey, ttl)
end

return {1, applied, stale, duplicate, seq, event_id, behind}
"""


@dataclass
class ApplyResult:
    found: bool
    applied: int
    stale: int
    duplicate: int
    seq: int
    event_id: str

    @property
    def timeline_added(self) -> bool:
        return bool(self.event_id) and not self.duplicate


class Processor:
    """Applies one event to Redis and queues the PostgreSQL write."""

    def __init__(self, redis, settings, db=None) -> None:
        self.redis = redis
        self.settings = settings
        self.db = db
        self._script = redis.register_script(APPLY_LUA)
        self.dirty: dict[int, None] = {}
        self.pending_events: list[dict] = []

    async def apply(self, event: dict) -> ApplyResult:
        from .store import MATCHES_LIVE, events_key, match_key, seen_key

        match_id = int(event["match_id"])
        is_timeline = event["type"] in TIMELINE_EVENT_TYPES
        payload = ""
        if is_timeline:
            body = {
                "event_id": event.get("event_id") or EID_PLACEHOLDER,
                "seq": event.get("seq") if event.get("seq") is not None else SEQ_PLACEHOLDER,
                "type": event["type"],
                "minute": event["minute"],
                "score": event["score"],
                "ts": event["ts"],
            }
            if event.get("team"):
                body["team"] = event["team"]
            if event.get("player"):
                body["player"] = event["player"]
            if event.get("reason"):
                body["reason"] = event["reason"]
            payload = json.dumps(body, separators=(",", ":"))

        keys = [match_key(match_id), events_key(match_id), seen_key(match_id), MATCHES_LIVE]
        args = [
            match_id,
            event["type"],
            event["seq"] if event.get("seq") is not None else "",
            event["score"],
            event["minute"],
            event.get("team") or "",
            event.get("event_id") or "",
            payload,
            event.get("reason") or "",
            now_iso(),
            self.settings.finished_ttl,
        ]
        try:
            raw = await self._script(keys=keys, args=args)
        except Exception as exc:  # Redis down / script error
            raise ApiError("UNAVAILABLE", f"redis: {exc.__class__.__name__}")

        found, applied, stale, duplicate, seq, event_id, behind = (
            int(raw[0]),
            int(raw[1]),
            int(raw[2]),
            int(raw[3]),
            int(raw[4]),
            raw[5].decode() if isinstance(raw[5], bytes) else str(raw[5]),
            int(raw[6]),
        )

        if found < 0:
            # the match was deleted (or its keys expired) after the API checked
            return ApplyResult(False, 0, 0, 0, seq, event_id)

        # Every received event lands in exactly one bucket, so that
        # applied + duplicate + stale == received.
        if duplicate:
            await self._bump_counters(0, 0, 1)
        elif applied:
            await self._bump_counters(1, 0, 0)
        elif behind or stale:
            await self._bump_counters(0, 1, 0)
        else:
            await self._bump_counters(1, 0, 0)

        if is_timeline and not duplicate:
            self.pending_events.append(
                {
                    "event_id": event_id,
                    "match_id": match_id,
                    "seq": seq,
                    "type": event["type"],
                    "minute": event["minute"],
                    "team": event.get("team"),
                    "player": event.get("player"),
                    "reason": event.get("reason"),
                    "score": event["score"],
                    "ts": event["ts"],
                }
            )
        if applied or (is_timeline and not duplicate):
            self.dirty[match_id] = None

        return ApplyResult(True, applied, stale, duplicate, seq, event_id)

    async def _bump_counters(self, applied: int, stale: int, duplicate: int) -> None:
        try:
            pipe = self.redis.pipeline()
            pipe.incrby("stats:applied", applied)
            pipe.incrby("stats:stale", stale)
            pipe.incrby("stats:duplicate", duplicate)
            await pipe.execute()
        except Exception:  # counters are best effort
            log.warning("could not bump counters", exc_info=True)


class Flusher:
    """Writes the coalesced match state and new timeline rows to PostgreSQL."""

    def __init__(self, processor: Processor, db, settings) -> None:
        self.processor = processor
        self.db = db
        self.settings = settings
        self._task: Optional[asyncio.Task] = None
        self._stop = asyncio.Event()

    async def start(self) -> None:
        if self.db is None:
            return
        self._task = asyncio.create_task(self._run(), name="postgres-flusher")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        await self.flush_once()

    async def _run(self) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(self.settings.flush_interval)
            try:
                await self.flush_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.warning("flush failed", exc_info=True)

    async def flush_once(self) -> None:
        if self.db is None:
            return
        dirty = list(self.processor.dirty)
        self.processor.dirty.clear()
        pending = self.processor.pending_events
        self.processor.pending_events = []

        if pending:
            await self.db.insert_events(pending)
        if dirty:
            from .store import match_key

            pipe = self.processor.redis.pipeline()
            for match_id in dirty:
                pipe.hgetall(match_key(match_id))
            for state in await pipe.execute():
                if state:
                    await self.db.upsert_state({k: v for k, v in state.items()})


def to_db_timestamp(value: str) -> datetime:
    """'2025-02-01T20:00:00Z' or '2025-02-01T20:00:00' -> naive UTC datetime."""
    raw = value[:-1] if value.endswith("Z") else value
    return datetime.strptime(raw, "%Y-%m-%dT%H:%M:%S")
