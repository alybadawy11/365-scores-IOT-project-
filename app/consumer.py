"""Kafka consumer process: `python -m app.consumer`.

Reads the `match_updates` topic (consumer group `score-consumer`), applies each
event through the same atomic Lua script the API uses in memory/local mode, and
runs the periodic PostgreSQL flush. Scaling out is safe: the producer keys by
match_id, so all events for one match land on one partition and are applied by
one consumer, in order.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import time

import orjson

from .config import load_settings
from .processor import Flusher, Processor
from .runtime import build_pg, build_redis
from .store import Store
from .validation import ApiError

log = logging.getLogger("app.consumer")


def _configure_logging() -> None:
    level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


async def _ensure_topic(settings) -> None:
    """Create the topic with the documented partition count if it is missing."""
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic

    admin = AIOKafkaAdminClient(
        bootstrap_servers=settings.kafka_bootstrap, request_timeout_ms=10_000
    )
    try:
        await admin.start()
        await admin.create_topics(
            [
                NewTopic(
                    name=settings.kafka_topic,
                    num_partitions=settings.kafka_partitions,
                    replication_factor=1,
                )
            ]
        )
        log.info("created topic %s with %s partitions", settings.kafka_topic, settings.kafka_partitions)
    except Exception as exc:
        log.info(
            "topic %s left as-is (%s: %s)", settings.kafka_topic, type(exc).__name__, exc
        )
    finally:
        try:
            await admin.close()
        except Exception:  # pragma: no cover
            pass


async def _connect(settings, stop: asyncio.Event):
    """Start a consumer, retrying until Kafka is reachable or we are told to stop."""
    from aiokafka import AIOKafkaConsumer

    attempt = 0
    while not stop.is_set():
        attempt += 1
        consumer = AIOKafkaConsumer(
            settings.kafka_topic,
            bootstrap_servers=settings.kafka_bootstrap,
            group_id=settings.consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=200,
            value_deserializer=orjson.loads,
        )
        try:
            await asyncio.wait_for(
                consumer.start(), timeout=settings.kafka_start_timeout_seconds
            )
            await _ensure_topic(settings)
            log.info(
                "consumer ready: topic=%s group=%s bootstrap=%s",
                settings.kafka_topic,
                settings.consumer_group,
                settings.kafka_bootstrap,
            )
            return consumer
        except Exception as exc:
            log.error(
                "kafka not reachable on %s (attempt %s): %s: %s",
                settings.kafka_bootstrap,
                attempt,
                type(exc).__name__,
                exc,
            )
            try:
                await consumer.stop()
            except Exception:  # pragma: no cover
                pass
            await asyncio.sleep(min(5 * attempt, 30))
    return None


async def run(stop: asyncio.Event) -> int:
    settings = load_settings()
    if not settings.kafka_enabled:
        log.error("MODE=%s has no Kafka; the consumer only runs with MODE=full", settings.mode)
        return 2

    redis_client = await build_redis(settings)
    pg = await build_pg(settings)
    store = Store(redis_client, settings, pg)
    processor = Processor(redis_client, settings, store)

    consumer = await _connect(settings, stop)
    if consumer is None:
        log.info("stopped before connecting to kafka")
        try:
            await redis_client.aclose()
        except Exception:  # pragma: no cover
            pass
        if pg is not None:
            await pg.close()
        return 0

    flusher = Flusher(settings, redis_client, store)
    flush_task = asyncio.create_task(flusher.run(), name="postgres-flusher")

    applied = 0
    duplicates = 0
    stale = 0
    dropped = 0
    started = time.time()

    try:
        while not stop.is_set():
            batches = await consumer.getmany(timeout_ms=1000, max_records=200)
            if not batches:
                continue
            for _partition, messages in batches.items():
                for message in messages:
                    event = message.value
                    if not isinstance(event, dict) or "match_id" not in event:
                        log.warning("dropping malformed message at offset %s", message.offset)
                        dropped += 1
                        continue
                    try:
                        result = await processor.apply(event)
                        if result.applied:
                            applied += 1
                        else:
                            duplicates += 1
                    except ApiError as exc:
                        if exc.code == "MATCH_NOT_FOUND":
                            # The match was deleted (or never existed): nothing to apply.
                            log.warning(
                                "dropping event %s for unknown match %s",
                                event.get("event_id"),
                                event.get("match_id"),
                            )
                            dropped += 1
                        elif exc.code == "STALE_EVENT":
                            stale += 1
                            log.info(
                                "stale event %s (seq %s, last %s)",
                                event.get("event_id"),
                                event.get("seq"),
                                exc.details.get("last_seq"),
                            )
                        else:
                            log.error("apply failed for %s: %s", event.get("event_id"), exc)
                    except Exception:  # pragma: no cover
                        log.exception("apply crashed for %s", event.get("event_id"))
            await consumer.commit()
            if applied and applied % 100 == 0:
                log.info(
                    "applied=%s duplicates=%s stale=%s dropped=%s (%.0fs)",
                    applied,
                    duplicates,
                    stale,
                    dropped,
                    time.time() - started,
                )
    finally:
        log.info(
            "consumer stopping: applied=%s duplicates=%s stale=%s dropped=%s",
            applied,
            duplicates,
            stale,
            dropped,
        )
        flush_task.cancel()
        await asyncio.gather(flush_task, return_exceptions=True)
        try:
            await flusher.flush_once()
        except Exception:  # pragma: no cover
            log.exception("final flush failed")
        try:
            await consumer.commit()
        except Exception:  # pragma: no cover
            pass
        await consumer.stop()
        try:
            await redis_client.aclose()
        except Exception:  # pragma: no cover
            pass
        if pg is not None:
            await pg.close()
    return 0


def main() -> int:
    _configure_logging()
    stop = asyncio.Event()

    async def runner() -> int:
        loop = asyncio.get_running_loop()
        for signal_name in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(signal_name, stop.set)
            except NotImplementedError:  # pragma: no cover - Windows
                pass
        return await run(stop)

    return asyncio.run(runner())


if __name__ == "__main__":
    raise SystemExit(main())
