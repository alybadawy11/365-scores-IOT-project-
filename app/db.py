"""PostgreSQL: durable copy of match state and the timeline.

Redis serves every read on the hot path; PostgreSQL keeps the rows the schema in
``app/schema.sql`` describes. The consumer coalesces state changes and writes a
match at most once per flush interval (~1 s), as the contract asks.
"""

from __future__ import annotations

import logging
import pathlib
from typing import Optional, Sequence

import asyncpg

from .processor import to_db_timestamp

log = logging.getLogger("app.db")

SCHEMA_PATH = pathlib.Path(__file__).with_name("schema.sql")

UPSERT_MATCH = """
INSERT INTO matches (match_id, home_team, away_team, start_time, score, minute, status,
                     last_seq, yellow_home, red_home, yellow_away, red_away, updated_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
ON CONFLICT (match_id) DO UPDATE SET
  home_team   = EXCLUDED.home_team,
  away_team   = EXCLUDED.away_team,
  start_time  = EXCLUDED.start_time,
  score       = EXCLUDED.score,
  minute      = EXCLUDED.minute,
  status      = EXCLUDED.status,
  last_seq    = EXCLUDED.last_seq,
  yellow_home = EXCLUDED.yellow_home,
  red_home    = EXCLUDED.red_home,
  yellow_away = EXCLUDED.yellow_away,
  red_away    = EXCLUDED.red_away,
  updated_at  = EXCLUDED.updated_at
"""

INSERT_MATCH = """
INSERT INTO matches (match_id, home_team, away_team, start_time, score, minute, status,
                     last_seq, yellow_home, red_home, yellow_away, red_away, updated_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
ON CONFLICT (match_id) DO NOTHING
"""

INSERT_EVENT = """
INSERT INTO match_events (event_id, match_id, seq, type, minute, team, player, reason, score, ts)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
ON CONFLICT (event_id) DO NOTHING
"""


class Database:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    @classmethod
    async def connect(cls, dsn: str, min_size: int = 1, max_size: int = 8) -> "Database":
        pool = await asyncpg.create_pool(dsn=dsn, min_size=min_size, max_size=max_size)
        db = cls(pool)
        await db.ensure_schema()
        return db

    async def ensure_schema(self) -> None:
        sql = SCHEMA_PATH.read_text(encoding="utf-8")
        async with self.pool.acquire() as conn:
            await conn.execute(sql)

    async def close(self) -> None:
        await self.pool.close()

    async def ping(self) -> bool:
        try:
            await self.pool.fetchval("SELECT 1")
            return True
        except Exception:
            return False

    # -- writes --------------------------------------------------------------

    async def insert_match(self, data: dict) -> None:
        await self._write(data, INSERT_MATCH)

    async def upsert_state(self, state: dict[str, str]) -> None:
        await self._write(
            {
                "match_id": int(state["match_id"]),
                "home_team": state["home_team"],
                "away_team": state["away_team"],
                "start_time": state["start_time"],
                "score": state["score"],
                "minute": int(state["minute"]),
                "status": state["status"],
                "last_seq": int(state["last_seq"]),
                "yellow_home": int(state.get("yh", 0)),
                "red_home": int(state.get("rh", 0)),
                "yellow_away": int(state.get("ya", 0)),
                "red_away": int(state.get("ra", 0)),
                "updated_at": state["updated_at"],
            },
            UPSERT_MATCH,
        )

    async def _write(self, data: dict, query: str) -> None:
        await self.pool.execute(
            query,
            data["match_id"],
            data["home_team"],
            data["away_team"],
            to_db_timestamp(data["start_time"]),
            data["score"],
            data["minute"],
            data["status"],
            data["last_seq"],
            data["yellow_home"],
            data["red_home"],
            data["yellow_away"],
            data["red_away"],
            to_db_timestamp(data["updated_at"]),
        )

    async def insert_events(self, events: Sequence[dict]) -> None:
        if not events:
            return
        rows = [
            (
                event["event_id"],
                event["match_id"],
                event["seq"],
                event["type"],
                event["minute"],
                event.get("team"),
                event.get("player"),
                event.get("reason"),
                event["score"],
                to_db_timestamp(event["ts"]),
            )
            for event in events
        ]
        await self.pool.executemany(INSERT_EVENT, rows)

    # -- reads ---------------------------------------------------------------

    async def get_match(self, match_id: int) -> Optional[dict]:
        row = await self.pool.fetchrow("SELECT * FROM matches WHERE match_id = $1", match_id)
        return dict(row) if row else None

    async def list_matches(self) -> list[dict]:
        rows = await self.pool.fetch("SELECT * FROM matches ORDER BY match_id")
        return [dict(row) for row in rows]

    async def timeline(self, match_id: int, after_seq: int, limit: int) -> list[dict]:
        rows = await self.pool.fetch(
            "SELECT * FROM match_events WHERE match_id = $1 AND seq > $2 ORDER BY seq LIMIT $3",
            match_id,
            after_seq,
            limit,
        )
        return [dict(row) for row in rows]
