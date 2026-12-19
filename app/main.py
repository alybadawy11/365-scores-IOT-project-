"""FastAPI application: the 9 routes under /api/v1, validation, error format.

Route paths, methods, success status codes and payload shapes all come from
app/contract.py. This module only wires handlers to them.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import contract
from .bus import make_bus
from .config import load_settings
from .processor import Flusher, Processor
from .runtime import build_pg, build_redis
from .store import Store
from .validation import ApiError, error_body, validate_event, validate_match_create

log = logging.getLogger("app.main")

HTTP_STATUS_CODES = {404: "NOT_FOUND", 405: "METHOD_NOT_ALLOWED", 503: "SERVICE_UNAVAILABLE"}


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
    pg = await build_pg(settings)

    store = Store(redis_client, settings, pg)
    processor = Processor(redis_client, settings, store)
    bus = make_bus(settings, processor)

    app.state.redis = redis_client
    app.state.pg = pg
    app.state.store = store
    app.state.processor = processor
    app.state.bus = bus

    await bus.start()

    flusher_task = None
    # In full mode the consumer process owns the flush; elsewhere the API does.
    if settings.mode != "full" and pg is not None:
        flusher_task = asyncio.create_task(
            Flusher(settings, redis_client, store).run(), name="postgres-flusher"
        )
    app.state.flusher_task = flusher_task

    log.info("live score api ready: %s", json.dumps(settings.describe()))
    try:
        yield
    finally:
        if flusher_task is not None:
            flusher_task.cancel()
            await asyncio.gather(flusher_task, return_exceptions=True)
        await bus.stop()
        try:
            await redis_client.aclose()
        except Exception:  # pragma: no cover
            pass
        if pg is not None:
            await pg.close()


app = FastAPI(
    title="Live Score API",
    version="1.0.0",
    description="Real-time football score service (IoT course project).",
    lifespan=lifespan,
)


# ---------------------------------------------------------------------------
# Error format: {"error": {"code", "message", "details"}}
# ---------------------------------------------------------------------------


@app.exception_handler(ApiError)
async def api_error_handler(request: Request, exc: ApiError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status, content=error_body(exc.code, exc.message, exc.details)
    )


@app.exception_handler(RequestValidationError)
async def request_validation_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    details = [
        {
            "loc": [str(part) for part in error.get("loc", [])],
            "msg": error.get("msg", ""),
            "type": error.get("type", ""),
        }
        for error in exc.errors()
    ]
    return JSONResponse(
        status_code=422, content=error_body("VALIDATION_ERROR", details={"errors": details})
    )


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    code = HTTP_STATUS_CODES.get(exc.status_code)
    if code is not None:
        return JSONResponse(status_code=exc.status_code, content=error_body(code, str(exc.detail)))
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": {"code": f"HTTP_{exc.status_code}", "message": str(exc.detail)}},
    )


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    log.exception("unhandled error on %s %s", request.method, request.url.path)
    return JSONResponse(status_code=500, content=error_body("INTERNAL_ERROR"))


# ---------------------------------------------------------------------------
# Handlers
# ---------------------------------------------------------------------------


async def health(request: Request) -> dict[str, Any]:
    state = request.app.state
    settings = state.settings
    services: dict[str, Any] = {"redis": "ok", "postgres": "disabled", "kafka": "disabled"}

    try:
        await state.redis.ping()
    except Exception as exc:
        services["redis"] = f"unavailable ({exc.__class__.__name__})"

    if state.pg is not None:
        try:
            await state.pg.fetchval("SELECT 1")
            services["postgres"] = "ok"
        except Exception:
            services["postgres"] = "unavailable"
    elif settings.postgres_enabled:
        services["postgres"] = "unavailable"

    if settings.kafka_enabled:
        services["kafka"] = "ok" if getattr(state.bus, "connected", False) else "unavailable"

    return {
        "status": "ok" if services["redis"] == "ok" else "degraded",
        "mode": settings.mode,
        "version": contract.CONTRACT_VERSION,
        "uptime_seconds": round(time.time() - state.started_at, 1),
        "services": services,
        "routes": len(contract.ROUTES),
    }


async def create_match(request: Request, payload: contract.MatchCreate) -> dict[str, Any]:
    fields = validate_match_create(payload)
    match_id = fields.pop("match_id") or f"m-{uuid.uuid4().hex[:12]}"
    state = await request.app.state.store.create_match(match_id, fields)
    if state is None:
        raise ApiError("MATCH_EXISTS", details={"match_id": match_id})
    return contract.match_payload(state)


async def list_matches(
    request: Request,
    status: Optional[str] = Query(None, description="Filter by match status"),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    wanted = status.upper() if status else None
    if wanted is not None and wanted not in contract.STATUSES:
        raise ApiError(
            "VALIDATION_ERROR",
            message="unknown status filter",
            details={"status": status, "allowed": list(contract.STATUSES)},
        )
    states, total = await request.app.state.store.list_matches(
        status=wanted, limit=limit, offset=offset
    )
    return {
        "count": len(states),
        "total": total,
        "limit": limit,
        "offset": offset,
        "items": [contract.match_payload(state) for state in states],
    }


async def get_match(request: Request, match_id: str) -> dict[str, Any]:
    state = await request.app.state.store.get_match(match_id)
    if state is None:
        raise ApiError("MATCH_NOT_FOUND", details={"match_id": match_id})
    return contract.match_payload(state)


async def delete_match(request: Request, match_id: str) -> dict[str, Any]:
    deleted = await request.app.state.store.delete_match(match_id)
    if not deleted:
        raise ApiError("MATCH_NOT_FOUND", details={"match_id": match_id})
    return {"match_id": match_id, "deleted": True}


async def create_event(
    request: Request, match_id: str, payload: contract.EventIn
) -> dict[str, Any]:
    state = request.app.state
    if await state.store.get_match(match_id) is None:
        raise ApiError("MATCH_NOT_FOUND", details={"match_id": match_id})

    event = validate_event(payload)
    event["match_id"] = match_id
    result = await state.bus.publish(event)

    body: dict[str, Any] = {
        "match_id": match_id,
        "event_id": event["event_id"],
        "accepted": True,
        "applied": False,
        "duplicate": False,
        "seq": None,
        "status": "QUEUED",
    }
    if result is not None:
        body["applied"] = result.applied
        body["duplicate"] = result.duplicate
        body["seq"] = result.seq
        body["status"] = "APPLIED" if result.applied else "DUPLICATE"
        fresh = await state.store.get_match(match_id)
        if fresh is not None:
            body["state"] = contract.match_payload(fresh)
    return body


async def list_events(
    request: Request,
    match_id: str,
    since_seq: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=1000),
) -> dict[str, Any]:
    store = request.app.state.store
    if await store.get_match(match_id) is None:
        raise ApiError("MATCH_NOT_FOUND", details={"match_id": match_id})
    events = await store.get_events(match_id, since_seq=since_seq, limit=limit)
    return {
        "match_id": match_id,
        "count": len(events),
        "since_seq": since_seq,
        "items": [contract.event_payload(event) for event in events],
    }


async def get_score(request: Request, match_id: str) -> dict[str, Any]:
    state = await request.app.state.store.get_match(match_id)
    if state is None:
        raise ApiError("MATCH_NOT_FOUND", details={"match_id": match_id})
    return contract.score_payload(state)


async def stream_match(request: Request, match_id: str):
    state = request.app.state
    current = await state.store.get_match(match_id)
    if current is None:
        raise ApiError("MATCH_NOT_FOUND", details={"match_id": match_id})

    poll = state.settings.stream_poll_seconds
    heartbeat = state.settings.stream_heartbeat_seconds

    async def event_stream():
        last_signature: Optional[tuple] = None
        last_beat = time.monotonic()
        while True:
            if await request.is_disconnected():
                break
            latest = await state.store.get_match(match_id)
            if latest is None:
                yield 'event: gone\ndata: {"error": {"code": "MATCH_NOT_FOUND"}}\n\n'
                break
            signature = (latest["status_seq"], latest["last_seq"])
            if signature != last_signature:
                last_signature = signature
                payload = json.dumps(contract.score_payload(latest), separators=(",", ":"))
                yield f"event: state\ndata: {payload}\n\n"
                last_beat = time.monotonic()
            elif time.monotonic() - last_beat >= heartbeat:
                yield ": keepalive\n\n"
                last_beat = time.monotonic()
            await asyncio.sleep(poll)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


HANDLERS = {
    "health": health,
    "create_match": create_match,
    "list_matches": list_matches,
    "get_match": get_match,
    "delete_match": delete_match,
    "create_event": create_event,
    "list_events": list_events,
    "get_score": get_score,
    "stream_match": stream_match,
}


def register_routes(application: FastAPI) -> None:
    for spec in contract.ROUTES:
        handler = HANDLERS[spec["name"]]
        application.add_api_route(
            contract.API_PREFIX + spec["path"],
            handler,
            methods=[spec["method"]],
            status_code=spec["status_code"],
            name=spec["name"],
            summary=spec["summary"],
            response_model=None,
        )


register_routes(app)
