"""Shared runtime wiring: Redis client and PostgreSQL pool builders.

Both the API process (app/main.py) and the consumer process (app/consumer.py)
build the same two connections, so the logic lives here once.
"""

from __future__ import annotations

import logging

from .store import ensure_schema

log = logging.getLogger(__name__)


async def build_redis(settings):
    if settings.mode == "memory":
        import fakeredis

        return fakeredis.FakeAsyncRedis(decode_responses=True)
    import redis.asyncio as aioredis

    return aioredis.from_url(settings.redis_url, decode_responses=True)


async def build_pg(settings):
    if not settings.postgres_enabled:
        return None
    import asyncpg

    try:
        pool = await asyncpg.create_pool(settings.database_url, min_size=1, max_size=5, timeout=5)
        await ensure_schema(pool)
        log.info("postgres ready")
        return pool
    except Exception:
        log.exception("postgres unavailable; running without persistence")
        return None
