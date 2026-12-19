"""Redis reads, match creation, and the PostgreSQL fallback.

Redis is the source of truth while a match is live. Every match key carries a
TTL; when a key has expired the match is rebuilt from PostgreSQL (that is what
the extra `status_seq` column in the `matches` table is for: the restore knows
how many status transitions had already happened, so a late flush can never
move the match backwards).
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Optional

import orjson

from . import contract

log = logging.getLogger(__name__)

INDEX_KEY = "matches:index"
DIRTY_KEY = "dirty:matches"


def state_key(match_id: str) -> str:
    return f"match:{match_id}:state"


def events_key(match_id: str) -> str:
    return f"match:{match_id}:events"


def seen_key(match_id: str) -> str:
    return f"match:{match_id}:seen"


def flushed_key(match_id: str) -> str:
    return f"match:{match_id}:flushed_seq"


# Fields kept in the match state hash and in the matches table.
TEXT_FIELDS = (
    "match_id",
    "home_team",
    "away_team",
    "league",
    "venue",
    "kickoff_at",
    "status",
    "created_at",
    "updated_at",
)
INT_FIELDS = (
    "status_seq",
    "last_seq",
    "period",
    "home_score",
    "away_score",
    "home_yellow",
    "away_yellow",
    "home_red",
    "away_red",
    "event_count",
)
STATE_FIELDS = TEXT_FIELDS + INT_FIELDS


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _text(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        return value.decode()
    return value


# ---------------------------------------------------------------------------
# PostgreSQL schema and statements
# ---------------------------------------------------------------------------

SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS matches (
        match_id    TEXT PRIMARY KEY,
        home_team   TEXT NOT NULL,
        away_team   TEXT NOT NULL,
        league      TEXT,
        venue       TEXT,
        kickoff_at  TEXT,
        status      TEXT NOT NULL,
        status_seq  BIGINT NOT NULL DEFAULT 0,
        last_seq    BIGINT NOT NULL DEFAULT 0,
        period      INTEGER NOT NULL DEFAULT 0,
        home_score  INTEGER NOT NULL DEFAULT 0,
        away_score  INTEGER NOT NULL DEFAULT 0,
        home_yellow INTEGER NOT NULL DEFAULT 0,
        away_yellow INTEGER NOT NULL DEFAULT 0,
        home_red    INTEGER NOT NULL DEFAULT 0,
        away_red    INTEGER NOT NULL DEFAULT 0,
        event_count INTEGER NOT NULL DEFAULT 0,
        created_at  TEXT NOT NULL,
        updated_at  TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS match_events (
        match_id   TEXT NOT NULL,
        seq        BIGINT NOT NULL,
        event_id   TEXT NOT NULL,
        type       TEXT NOT NULL,
        team       TEXT,
        player     TEXT,
        minute     INTEGER,
        reason     TEXT,
        payload    TEXT NOT NULL,
        applied_at TEXT,
        PRIMARY KEY (match_id, seq)
    )
    """,
    "CREATE INDEX IF NOT EXISTS match_events_event_id_idx ON match_events (match_id, event_id)",
    "CREATE INDEX IF NOT EXISTS matches_status_idx ON matches (status)",
)

# status_seq / last_seq guard: an older flush can never overwrite newer state.
UPSERT_MATCH = """
INSERT INTO matches (
    match_id, home_team, away_team, league, venue, kickoff_at, status, status_seq,
    last_seq, period, home_score, away_score, home_yellow, away_yellow, home_red,
    away_red, event_count, created_at, updated_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
ON CONFLICT (match_id) DO UPDATE SET
    home_team = EXCLUDED.home_team,
    away_team = EXCLUDED.away_team,
    league = EXCLUDED.league,
    venue = EXCLUDED.venue,
    kickoff_at = EXCLUDED.kickoff_at,
    status = EXCLUDED.status,
    status_seq = EXCLUDED.status_seq,
    last_seq = EXCLUDED.last_seq,
    period = EXCLUDED.period,
    home_score = EXCLUDED.home_score,
    away_score = EXCLUDED.away_score,
    home_yellow = EXCLUDED.home_yellow,
    away_yellow = EXCLUDED.away_yellow,
    home_red = EXCLUDED.home_red,
    away_red = EXCLUDED.away_red,
    event_count = EXCLUDED.event_count,
    updated_at = EXCLUDED.updated_at
WHERE matches.status_seq <= EXCLUDED.status_seq
  AND matches.last_seq <= EXCLUDED.last_seq
"""

INSERT_EVENT = """
INSERT INTO match_events (match_id, seq, event_id, type, team, player, minute, reason, payload, applied_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (match_id, seq) DO NOTHING
"""

SELECT_MATCH = "SELECT * FROM matches WHERE match_id = $1"

SELECT_EVENTS = "SELECT * FROM match_events WHERE match_id = $1 ORDER BY seq ASC LIMIT $2"

DELETE_MATCH_EVENTS = "DELETE FROM match_events WHERE match_id = $1"
DELETE_MATCH = "DELETE FROM matches WHERE match_id = $1"


async def ensure_schema(pool) -> None:
    async with pool.acquire() as conn:
        for statement in SCHEMA_STATEMENTS:
            await conn.execute(statement)


class Store:
    """All Redis and PostgreSQL access used by the API, the consumer and the flusher."""

    def __init__(self, redis, settings, pg=None) -> None:
        self.redis = redis
        self.settings = settings
        self.pg = pg

    # -- helpers ----------------------------------------------------------

    @staticmethod
    def normalise(raw: dict) -> dict:
        """Turn a raw hash/row mapping into typed fields."""
        out: dict[str, Any] = {}
        for field in TEXT_FIELDS:
            value = _text(raw.get(field))
            if isinstance(value, str) and value == "":
                value = None
            out[field] = value
        for field in INT_FIELDS:
            value = _text(raw.get(field))
            try:
                out[field] = int(value) if value not in (None, "") else 0
            except (TypeError, ValueError):
                out[field] = 0
        return out

    @staticmethod
    def hash_mapping(state: dict) -> dict:
        return {field: ("" if state.get(field) is None else str(state[field])) for field in STATE_FIELDS}

    # -- match lifecycle --------------------------------------------------

    async def create_match(self, match_id: str, fields: dict) -> Optional[dict]:
        """Create the match in Redis. Returns None when the id is taken."""
        now = utcnow()
        key = state_key(match_id)
        created = await self.redis.hsetnx(key, "match_id", match_id)
        if not created:
            return None

        state = {
            "match_id": match_id,
            "home_team": fields["home_team"],
            "away_team": fields["away_team"],
            "league": fields.get("league"),
            "venue": fields.get("venue"),
            "kickoff_at": fields.get("kickoff_at"),
            "status": contract.STATUS_SCHEDULED,
            "status_seq": 0,
            "last_seq": 0,
            "period": 0,
            "home_score": 0,
            "away_score": 0,
            "home_yellow": 0,
            "away_yellow": 0,
            "home_red": 0,
            "away_red": 0,
            "event_count": 0,
            "created_at": now,
            "updated_at": now,
        }
        await self.redis.hset(key, mapping=self.hash_mapping(state))
        await self.redis.expire(key, self.settings.match_ttl_seconds)
        await self.redis.sadd(INDEX_KEY, match_id)
        await self.persist_state(state)
        return state

    async def get_match(self, match_id: str) -> Optional[dict]:
        """Read the match from Redis, falling back to PostgreSQL when the key expired."""
        raw = await self.redis.hgetall(state_key(match_id))
        if raw:
            return self.normalise(raw)
        return await self.restore(match_id)

    async def match_exists(self, match_id: str) -> bool:
        return bool(await self.redis.exists(state_key(match_id))) or bool(
            await self.pg_exists(match_id)
        )

    async def list_matches(
        self, status: Optional[str] = None, limit: int = 50, offset: int = 0
    ) -> tuple[list[dict], int]:
        ids = [_text(m) for m in await self.redis.smembers(INDEX_KEY)]
        states: list[dict] = []
        for match_id in sorted(ids):
            state = await self.get_match(match_id)
            if state is None:
                continue
            if status is not None and state["status"] != status:
                continue
            states.append(state)
        states.sort(key=lambda s: (s["created_at"] or "", s["match_id"]), reverse=True)
        return states[offset : offset + limit], len(states)

    async def delete_match(self, match_id: str) -> bool:
        existed = bool(await self.redis.exists(state_key(match_id)))
        if not existed:
            state = await self.restore(match_id)
            if state is None:
                return False
        await self.redis.delete(
            state_key(match_id), events_key(match_id), seen_key(match_id), flushed_key(match_id)
        )
        await self.redis.srem(INDEX_KEY, match_id)
        await self.redis.srem(DIRTY_KEY, match_id)
        if self.pg is not None:
            try:
                await self.pg.execute(DELETE_MATCH_EVENTS, match_id)
                await self.pg.execute(DELETE_MATCH, match_id)
            except Exception:  # pragma: no cover - persistence is best effort
                log.exception("postgres delete failed for %s", match_id)
        return True

    async def get_events(self, match_id: str, since_seq: int = 0, limit: int = 100) -> list[dict]:
        raw = await self.redis.lrange(events_key(match_id), 0, -1)
        events: list[dict] = []
        for item in raw:
            try:
                event = orjson.loads(item)
            except Exception:  # pragma: no cover - a corrupt list entry should not break reads
                log.warning("skipping unreadable event entry for %s", match_id)
                continue
            if int(event.get("seq") or 0) > since_seq:
                events.append(event)
        events.sort(key=lambda e: int(e.get("seq") or 0))
        return events[:limit]

    # -- PostgreSQL -------------------------------------------------------

    async def persist_state(self, state: dict) -> None:
        if self.pg is None:
            return
        try:
            await self.pg.execute(
                UPSERT_MATCH,
                state["match_id"],
                state["home_team"],
                state["away_team"],
                state["league"],
                state["venue"],
                state["kickoff_at"],
                state["status"],
                state["status_seq"],
                state["last_seq"],
                state["period"],
                state["home_score"],
                state["away_score"],
                state["home_yellow"],
                state["away_yellow"],
                state["home_red"],
                state["away_red"],
                state["event_count"],
                state["created_at"],
                state["updated_at"],
            )
        except Exception:  # pragma: no cover - persistence is best effort
            log.exception("postgres upsert failed for %s", state.get("match_id"))

    async def persist_events(self, match_id: str, events: list[dict]) -> None:
        if self.pg is None or not events:
            return
        rows = [
            (
                match_id,
                int(event.get("seq") or 0),
                str(event.get("event_id") or ""),
                str(event.get("type") or ""),
                event.get("team"),
                event.get("player"),
                event.get("minute"),
                event.get("reason"),
                orjson.dumps(event).decode(),
                event.get("applied_at"),
            )
            for event in events
        ]
        try:
            await self.pg.executemany(INSERT_EVENT, rows)
        except Exception:  # pragma: no cover
            log.exception("postgres event insert failed for %s", match_id)

    async def pg_exists(self, match_id: str) -> bool:
        if self.pg is None:
            return False
        try:
            row = await self.pg.fetchrow(SELECT_MATCH, match_id)
        except Exception:  # pragma: no cover
            log.exception("postgres lookup failed for %s", match_id)
            return False
        return row is not None

    async def restore(self, match_id: str) -> Optional[dict]:
        """Rebuild the Redis state (and event log) for a match from PostgreSQL."""
        if self.pg is None:
            return None
        try:
            row = await self.pg.fetchrow(SELECT_MATCH, match_id)
        except Exception:  # pragma: no cover
            log.exception("postgres restore failed for %s", match_id)
            return None
        if row is None:
            return None

        state = self.normalise(dict(row))
        key = state_key(match_id)
        await self.redis.hset(key, mapping=self.hash_mapping(state))
        await self.redis.expire(key, self.settings.match_ttl_seconds)
        await self.redis.sadd(INDEX_KEY, match_id)

        try:
            rows = await self.pg.fetch(SELECT_EVENTS, match_id, self.settings.events_cap)
        except Exception:  # pragma: no cover
            rows = []

        if rows:
            pipe = self.redis.pipeline()
            pipe.delete(events_key(match_id))
            pipe.delete(seen_key(match_id))
            for event_row in rows:
                pipe.rpush(events_key(match_id), event_row["payload"])
                pipe.hset(seen_key(match_id), event_row["event_id"], int(event_row["seq"]))
            pipe.expire(events_key(match_id), self.settings.match_ttl_seconds)
            pipe.expire(seen_key(match_id), self.settings.match_ttl_seconds)
            pipe.set(
                flushed_key(match_id),
                int(rows[-1]["seq"]),
                ex=self.settings.match_ttl_seconds,
            )
            await pipe.execute()

        log.info("restored match %s from postgres (status_seq=%s)", match_id, state["status_seq"])
        return state
