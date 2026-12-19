"""Kafka consumer: group ``score-consumer``, one event at a time, in order.

Run with ``python -m app.consumer`` (docker compose starts one container, scale
it with ``docker compose up --scale consumer=3``; 12 partitions in the topic let
each instance take whole partitions).
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal

from .config import load_settings
from .errors import ApiError
from .processor import Flusher, Processor
from .runtime import build_db, build_redis

log = logging.getLogger("app.consumer")


async def main() -> None:
    settings = load_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    if not settings.kafka_enabled:
        log.warning("MODE=%s has no Kafka; the API applies events in-process", settings.mode)

    from aiokafka import AIOKafkaConsumer

    redis_client = await build_redis(settings)
    db = await build_db(settings)
    processor = Processor(redis_client, settings, db)
    flusher = Flusher(processor, db, settings)
    await flusher.start()

    consumer = AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=settings.consumer_group,
        enable_auto_commit=True,
        auto_offset_reset="earliest",
        max_poll_records=500,
    )
    while True:
        try:
            await consumer.start()
            break
        except Exception as exc:  # broker not up yet
            log.warning("kafka not ready (%s); retrying in 3s", exc)
            await asyncio.sleep(3)
    log.info(
        "consuming %s as group %s from %s",
        settings.kafka_topic,
        settings.consumer_group,
        settings.kafka_bootstrap,
    )

    stop = asyncio.Event()

    def _stop(*_: object) -> None:
        stop.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _stop)
        except NotImplementedError:  # pragma: no cover
            pass

    applied = 0
    try:
        while not stop.is_set():
            batches = await consumer.getmany(timeout_ms=200, max_records=500)
            for messages in batches.values():
                for message in messages:
                    try:
                        event = json.loads(message.value)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        log.warning("dropping unparseable kafka message")
                        continue
                    try:
                        await processor.apply(event)
                    except ApiError as exc:
                        log.warning("could not apply event: %s", exc)
                        continue
                    except Exception:
                        log.warning("could not apply event", exc_info=True)
                        continue
                    applied += 1
                    if applied % 5000 == 0:
                        log.info("applied %d events", applied)
    finally:
        await consumer.stop()
        await flusher.stop()
        try:
            await redis_client.aclose()
        except Exception:
            pass
        if db is not None:
            await db.close()
        log.info("consumer stopped after %d events", applied)


if __name__ == "__main__":
    asyncio.run(main())
