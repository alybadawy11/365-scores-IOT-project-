"""Redis as the live store: the hot path for scores, the timeline and idempotency.

Key layout (see README):

    match:{id}          hash   home_team, away_team, start_time, score, minute, status,
                               last_seq, status_seq, yh, rh, ya, ra, updated_at
    match:{id}:events   zset   timeline events (JSON), score = seq
    match:{id}:seen     set    event_ids of timeline events (idempotency)
    matches:ids         set    every known match id
    matches:live        set    ids whose status is LIVE or HALF_TIME
"""

from __future__ import annotations

import json
import logging
from typing import Any, Optional

from .errors import ApiError
from .validation import LIVE_STATUSES, now_iso

log = logging.getLogger("app.store")

MATCHES_IDS = "matches:ids"
MATCHES_LIVE = "matches:live"


def match_key(match_id: int | str) -> str:
    return f"match:{match_id}"


def events_key(match_id: int | str) -> str:
    return f"match:{match_id}:events"


def seen_key(match_id: int | str) -> str:
    return f"match:{match_id}:seen"


def score_view(state: dict[str, str]) -> dict[str, Any]:
    """Route 4 payload."""
    return {
        "match_id": int(state["match_id"]),
        "home_team": state["home_team"],
        "away_team": state["away_team"],
        "score": state["score"],
        "minute": int(state["minute"]),
        "status": state["status"],
    }


def match_view(state: dict[str, str]) -> dict[str, Any]:
    """Routes 2 and 3 payload: ScoreView plus start_time, cards, updated_at."""
    view = score_view(state)
    view["start_time"] = state["start_time"]
    view["cards"] = {
        "home": {"yellow": int(state.get("yh", 0)), "red": int(state.get("rh", 0))},
        "away": {"yellow": int(state.get("ya", 0)), "red": int(state.get("ra", 0))},
    }
    view["updated_at"] = state["updated_at"]
    return view


class RedisStore:
    def __init__(self, redis, settings, db=None) -> None:
        self.redis = redis
        self.settings = settings
        self.db = db

    # -- creation ------------------------------------------------------------

    async def create_match(self, data: dict) -> None:
        match_id = data["match_id"]
        if self.db is not None and await self.db.get_match(match_id) is not None:
            raise ApiError("MATCH_ALREADY_EXISTS")
        added = await self.redis.sadd(MATCHES_IDS, match_id)
        if not added:
            raise ApiError("MATCH_ALREADY_EXISTS")

        now = now_iso()
        key = match_key(match_id)
        await self.redis.delete(events_key(match_id), seen_key(match_id))
        await self.redis.hset(
            key,
            mapping={
                "match_id": match_id,
                "home_team": data["home_team"],
                "away_team": data["away_team"],
                "start_time": data["start_time"],
                "score": "0-0",
                "minute": 0,
                "status": "SCHEDULED",
                "last_seq": 0,
                "status_seq": 0,
                "yh": 0,
                "rh": 0,
                "ya": 0,
                "ra": 0,
                "updated_at": now,
            },
        )
        if self.db is not None:
            await self.db.insert_match(
                {
                    **data,
                    "score": "0-0",
                    "minute": 0,
                    "status": "SCHEDULED",
                    "last_seq": 0,
                    "yellow_home": 0,
                    "red_home": 0,
                    "yellow_away": 0,
                    "red_away": 0,
                    "updated_at": now,
                }
            )

    # -- reads ---------------------------------------------------------------

    async def get_state(self, match_id: int) -> Optional[dict[str, str]]:
        """The match hash, falling back to PostgreSQL and repopulating Redis."""
        state = await self.redis.hgetall(match_key(match_id))
        if state:
            return {k: v for k, v in state.items()}
        if self.db is None:
            return None
        row = await self.db.get_match(match_id)
        if row is None:
            return None
        state = self._state_from_row(row)
        await self._repopulate(state)
        return state

    async def exists(self, match_id: int) -> bool:
        if await self.redis.sismember(MATCHES_IDS, match_id):
            return True
        if self.db is None:
            return False
        row = await self.db.get_match(match_id)
        if row is None:
            return False
        await self.redis.sadd(MATCHES_IDS, match_id)
        await self._repopulate(self._state_from_row(row))
        return True

    async def list_matches(self, status: str, limit: int, offset: int) -> tuple[int, list[dict]]:
        ids = await self.redis.smembers(MATCHES_IDS)
        states: list[dict[str, str]] = []
        if ids:
            pipe = self.redis.pipeline()
            for raw_id in ids:
                pipe.hgetall(match_key(raw_id))
            for state in await pipe.execute():
                if state:
                    states.append({k: v for k, v in state.items()})
        elif self.db is not None:
            for row in await self.db.list_matches():
                states.append(self._state_from_row(row))
                await self.redis.sadd(MATCHES_IDS, row["match_id"])
                await self._repopulate(self._state_from_row(row), ttl=False)

        wanted = status.lower()
        if wanted == "live":
            states = [s for s in states if s.get("status") in LIVE_STATUSES]
        elif wanted in ("scheduled", "finished"):
            target = "SCHEDULED" if wanted == "scheduled" else "FINISHED"
            states = [s for s in states if s.get("status") == target]

        states.sort(key=lambda s: int(s["match_id"]))
        total = len(states)
        page = states[offset : offset + limit]
        return total, [match_view(s) for s in page]

    async def timeline(self, match_id: int, after_seq: int, limit: int) -> list[dict]:
        raw = await self.redis.zrangebyscore(
            events_key(match_id), f"({after_seq}", "+inf", start=0, num=limit
        )
        if raw:
            return [json.loads(item) for item in raw]
        if self.db is None:
            return []
        rows = await self.db.timeline(match_id, after_seq, limit)
        return [self._event_from_row(row) for row in rows]

    # -- helpers -------------------------------------------------------------

    @staticmethod
    def _state_from_row(row: dict) -> dict[str, str]:
        start = row["start_time"]
        updated = row["updated_at"]
        return {
            "match_id": str(row["match_id"]),
            "home_team": row["home_team"],
            "away_team": row["away_team"],
            "start_time": start.strftime("%Y-%m-%dT%H:%M:%S") if hasattr(start, "strftime") else str(start),
            "score": row["score"],
            "minute": str(row["minute"]),
            "status": row["status"],
            "last_seq": str(row["last_seq"]),
            # The schema keeps status_seq in Redis only; a restored match resumes
            # from the last applied seq, which is the best available bound.
            "status_seq": str(row["last_seq"]),
            "yh": str(row["yellow_home"]),
            "rh": str(row["red_home"]),
            "ya": str(row["yellow_away"]),
            "ra": str(row["red_away"]),
            "updated_at": updated.strftime("%Y-%m-%dT%H:%M:%SZ") if hasattr(updated, "strftime") else str(updated),
        }

    async def _repopulate(self, state: dict[str, str], ttl: bool = True) -> None:
        key = match_key(state["match_id"])
        await self.redis.hset(key, mapping=state)
        if state.get("status") == "FINISHED" and ttl:
            for name in (key, events_key(state["match_id"]), seen_key(state["match_id"])):
                await self.redis.expire(name, self.settings.finished_ttl)

    @staticmethod
    def _event_from_row(row: dict) -> dict:
        body: dict[str, Any] = {
            "event_id": row["event_id"],
            "seq": int(row["seq"]),
            "type": row["type"],
            "minute": int(row["minute"]),
            "score": row["score"],
            "ts": row["ts"].strftime("%Y-%m-%dT%H:%M:%SZ") if hasattr(row["ts"], "strftime") else str(row["ts"]),
        }
        if row.get("team"):
            body["team"] = row["team"]
        if row.get("player"):
            body["player"] = row["player"]
        if row.get("reason"):
            body["reason"] = row["reason"]
        return body
