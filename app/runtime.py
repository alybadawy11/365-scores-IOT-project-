"""Builds the clients the app needs for the configured mode."""

from __future__ import annotations

import logging
from typing import Optional

from .db import Database

log = logging.getLogger("app.runtime")


async def build_redis(settings):
    if settings.mode == "memory":
        from fakeredis import aioredis as fake_aioredis

        log.info("redis: fakeredis (memory mode)")
        return fake_aioredis.FakeRedis(decode_responses=True)

    import redis.asyncio as aioredis

    log.info("redis: %s", settings.redis_url)
    return aioredis.from_url(settings.redis_url, decode_responses=True)


async def build_db(settings) -> Optional[Database]:
    if not settings.postgres_enabled:
        return None
    log.info("postgres: %s", settings.database_url)
    try:
        return await Database.connect(settings.database_url)
    except Exception as exc:  # /health reports 503 until PostgreSQL is back
        log.warning("postgres unavailable at startup: %s", exc)
        return None
