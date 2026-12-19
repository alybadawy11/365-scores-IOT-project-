"""The nine HTTP routes of the contract, all under /api/v1."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from .bus import make_bus
from .config import load_settings
from .errors import ApiError, error_body
from .processor import Flusher, Processor
from .runtime import build_db, build_redis
from .store import MATCHES_IDS, RedisStore, match_view, score_view
from .validation import now_iso, validate_event, validate_match_create

log = logging.getLogger("app.main")

API = "/api/v1"
HTTP_CODES = {404: "NOT_FOUND", 405: "METHOD_NOT_ALLOWED"}


def _configure_logging() -> None:
    level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    _configure_logging()
    settings = load_settings()
    app.state.settings = settings
    app.state.started_at = time.time()

    redis_client = await build_redis(settings)
    db = await build_db(settings)
    store = RedisStore(redis_client, settings, db)
    processor = Processor(redis_client, settings, db)
    bus = make_bus(settings, processor)

    app.state.redis = redis_client
    app.state.db = db
    app.state.store = store
    app.state.processor = processor
    app.state.bus = bus

    try:
        await bus.start()
    except Exception as exc:  # Kafka may come up after the API
        log.warning("bus not ready at startup: %s", exc)

    flusher = None
    # In full mode the consumer process owns the PostgreSQL flush.
    if settings.mode != "full" and db is not None:
        flusher = Flusher(processor, db, settings)
        await flusher.start()
    app.state.flusher = flusher

    log.info("live score api ready: %s", json.dumps(settings.describe()))
    try:
        yield
    finally:
        if flusher is not None:
            await flusher.stop()
        await bus.stop()
        try:
            await redis_client.aclose()
        except Exception:
            pass
        if db is not None:
            await db.close()


app = FastAPI(title="Live Score API", version="1.0.0", lifespan=lifespan)


# ---------------------------------------------------------------------------
# Error format: {"status": "error", "code": ..., "message": ...}
# ---------------------------------------------------------------------------


@app.exception_handler(ApiError)
async def api_error_handler(request: Request, exc: ApiError) -> JSONResponse:
    return JSONResponse(status_code=exc.status, content=exc.body())


@app.exception_handler(StarletteHTTPException)
async def http_error_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    code = HTTP_CODES.get(exc.status_code, f"HTTP_{exc.status_code}")
    return JSONResponse(
        status_code=exc.status_code, content=error_body(code, str(exc.detail))
    )


UNAVAILABLE_MODULES = ("redis", "asyncpg", "aiokafka", "kafka")


def _is_unavailable(exc: Exception) -> bool:
    module = (type(exc).__module__ or "").split(".")[0]
    return isinstance(exc, (ConnectionError, OSError, asyncio.TimeoutError)) or module in UNAVAILABLE_MODULES


@app.exception_handler(Exception)
async def unhandled_handler(request: Request, exc: Exception) -> JSONResponse:
    if _is_unavailable(exc):
        log.warning(
            "dependency unavailable on %s %s: %s",
            request.method,
            request.url.path,
            type(exc).__name__,
        )
        return JSONResponse(status_code=503, content=error_body("UNAVAILABLE", "dependency unavailable"))
    log.exception("unhandled error on %s %s", request.method, request.url.path)
    return JSONResponse(status_code=500, content=error_body("INTERNAL_ERROR"))


@app.middleware("http")
async def count_requests(request: Request, call_next):
    if request.url.path.startswith(API):
        try:
            await request.app.state.redis.incr("stats:requests")
        except Exception:
            pass
    return await call_next(request)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _json_body(request: Request) -> Any:
    raw = await request.body()
    if not raw:
        raise ApiError("INVALID_JSON", "empty body")
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise ApiError("INVALID_JSON", "body is not valid json")


def _match_id(raw: str) -> int:
    try:
        return int(raw)
    except (TypeError, ValueError):
        raise ApiError("MATCH_NOT_FOUND")


def _query_int(request: Request, name: str, default: int, low: int, high: Optional[int] = None) -> int:
    raw = request.query_params.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ApiError("VALIDATION_ERROR", f"{name} must be an integer")
    if value < low or (high is not None and value > high):
        bound = f"{low}-{high}" if high is not None else f">= {low}"
        raise ApiError("VALIDATION_ERROR", f"{name} must be {bound}")
    return value


async def _known_matches(store: RedisStore, ids: set[int]) -> set[int]:
    if not ids:
        return set()
    ordered = sorted(ids)
    flags = await store.redis.smismember(MATCHES_IDS, ordered)
    known = {mid for mid, flag in zip(ordered, flags) if flag}
    for mid in ordered:
        if mid not in known and await store.exists(mid):
            known.add(mid)
    return known


async def _count(redis, *names: str, by: int = 1) -> None:
    try:
        pipe = redis.pipeline()
        for name in names:
            pipe.incrby(f"stats:{name}", by)
        await pipe.execute()
    except Exception:
        pass


# ---------------------------------------------------------------------------
# 1. Create match
# ---------------------------------------------------------------------------


@app.post(API + "/matches", status_code=201)
async def create_match(request: Request) -> dict[str, Any]:
    body = await _json_body(request)
    data = validate_match_create(body)
    await request.app.state.store.create_match(data)
    return {"status": "created", "match_id": data["match_id"]}


# ---------------------------------------------------------------------------
# 2. List matches
# ---------------------------------------------------------------------------


@app.get(API + "/matches")
async def list_matches(request: Request) -> dict[str, Any]:
    status = (request.query_params.get("status") or "all").strip().lower()
    if status not in ("all", "live", "scheduled", "finished"):
        raise ApiError(
            "VALIDATION_ERROR", "status must be one of all, live, scheduled, finished"
        )
    limit = _query_int(request, "limit", 50, 1, 500)
    offset = _query_int(request, "offset", 0, 0)
    total, matches = await request.app.state.store.list_matches(status, limit, offset)
    return {"total": total, "limit": limit, "offset": offset, "matches": matches}


# ---------------------------------------------------------------------------
# 3. Get match
# ---------------------------------------------------------------------------


@app.get(API + "/matches/{match_id}")
async def get_match(request: Request, match_id: str) -> dict[str, Any]:
    mid = _match_id(match_id)
    state = await request.app.state.store.get_state(mid)
    if state is None:
        raise ApiError("MATCH_NOT_FOUND")
    return match_view(state)


# ---------------------------------------------------------------------------
# 4. Get live score (hot path, Redis)
# ---------------------------------------------------------------------------


@app.get(API + "/matches/{match_id}/score")
async def get_score(request: Request, match_id: str) -> dict[str, Any]:
    mid = _match_id(match_id)
    state = await request.app.state.store.get_state(mid)
    if state is None:
        raise ApiError("MATCH_NOT_FOUND")
    return score_view(state)


# ---------------------------------------------------------------------------
# 5. Match timeline
# ---------------------------------------------------------------------------


@app.get(API + "/matches/{match_id}/events")
async def get_events(request: Request, match_id: str) -> dict[str, Any]:
    settings = request.app.state.settings
    mid = _match_id(match_id)
    after_seq = _query_int(request, "after_seq", 0, 0)
    limit = _query_int(request, "limit", 100, 1, settings.timeline_limit_max)
    if await request.app.state.store.get_state(mid) is None:
        raise ApiError("MATCH_NOT_FOUND")
    events = await request.app.state.store.timeline(mid, after_seq, limit)
    return {"match_id": mid, "events": events}


# ---------------------------------------------------------------------------
# 6. Ingest one event
# ---------------------------------------------------------------------------


@app.post(API + "/events", status_code=202)
async def post_event(request: Request) -> dict[str, Any]:
    state = request.app.state
    body = await _json_body(request)
    if not isinstance(body, dict):
        raise ApiError("INVALID_BODY", "body must be a json object")
    try:
        event = validate_event(body)
        known = await state.store.exists(event["match_id"])
    except ApiError:
        await _count(state.redis, "rejected")
        raise
    if not known:
        await _count(state.redis, "rejected")
        raise ApiError("MATCH_NOT_FOUND")
    await state.bus.publish(event)
    await _count(state.redis, "received")
    return {"status": "accepted"}


# ---------------------------------------------------------------------------
# 7. Ingest many events
# ---------------------------------------------------------------------------


@app.post(API + "/events/batch", status_code=202)
async def post_events_batch(request: Request) -> dict[str, Any]:
    state = request.app.state
    settings = state.settings
    body = await _json_body(request)
    if not isinstance(body, dict):
        raise ApiError("INVALID_BODY", "body must be a json object")
    events_raw = body.get("events")
    if events_raw is None:
        raise ApiError("INVALID_BODY", "events is required")
    if not isinstance(events_raw, list):
        raise ApiError("INVALID_BODY", "events must be a list")
    if len(events_raw) > settings.batch_max:
        raise ApiError("BATCH_TOO_LARGE")

    errors: list[dict[str, Any]] = []
    candidates: list[tuple[int, dict]] = []
    for index, raw in enumerate(events_raw):
        try:
            candidates.append((index, validate_event(raw)))
        except ApiError as exc:
            errors.append({"index": index, "code": exc.code})

    known = await _known_matches(state.store, {event["match_id"] for _, event in candidates})
    publish: list[dict] = []
    for index, event in candidates:
        if event["match_id"] not in known:
            errors.append({"index": index, "code": "MATCH_NOT_FOUND"})
        else:
            publish.append(event)

    await state.bus.publish_batch(publish)
    errors.sort(key=lambda item: item["index"])
    await _count(state.redis, "received", by=len(publish))
    await _count(state.redis, "rejected", by=len(errors))
    return {
        "status": "accepted",
        "accepted": len(publish),
        "rejected": len(errors),
        "errors": errors[:10],
    }


# ---------------------------------------------------------------------------
# 8. Health
# ---------------------------------------------------------------------------


@app.get(API + "/health")
async def health(request: Request) -> dict[str, Any]:
    state = request.app.state
    healthy = True
    try:
        await state.redis.ping()
    except Exception:
        healthy = False
    if state.settings.postgres_enabled and (state.db is None or not await state.db.ping()):
        healthy = False
    try:
        if not await state.bus.probe():
            healthy = False
    except Exception:
        healthy = False
    if not healthy:
        raise ApiError("UNAVAILABLE", "dependency unavailable")
    return {"status": "ok", "time": now_iso()}


# ---------------------------------------------------------------------------
# 9. Stats
# ---------------------------------------------------------------------------


@app.get(API + "/stats")
async def stats(request: Request) -> dict[str, Any]:
    state = request.app.state
    names = ("received", "applied", "duplicate", "stale", "rejected", "requests")
    try:
        pipe = state.redis.pipeline()
        for name in names:
            pipe.get(f"stats:{name}")
        values = await pipe.execute()
        matches = await state.redis.scard(MATCHES_IDS)
    except Exception as exc:
        raise ApiError("UNAVAILABLE", f"redis: {exc.__class__.__name__}")

    counts = {name: int(value or 0) for name, value in zip(names, values)}
    uptime = max(time.time() - state.started_at, 0.001)
    return {
        "events_received": counts["received"],
        "events_applied": counts["applied"],
        "events_duplicate": counts["duplicate"],
        "events_stale": counts["stale"],
        "events_rejected": counts["rejected"],
        "events_per_sec": round(counts["received"] / uptime, 1),
        "requests": counts["requests"],
        "matches": int(matches),
        "uptime_sec": round(uptime, 1),
    }
