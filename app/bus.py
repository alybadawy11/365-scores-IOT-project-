"""How an accepted event reaches the processor.

  memory / local -> DirectBus: an in-process asyncio queue, applied in arrival
                    order by this same process, so the POST can answer with the
                    assigned seq straight away.
  full           -> KafkaBus: published to the `match_updates` topic, keyed by
                    match_id so every event of one match lands on one partition
                    and is applied in order by exactly one consumer.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Optional

import orjson

from .processor import ApplyResult
from .validation import ApiError

log = logging.getLogger(__name__)


class DirectBus:
    """In-process queue used by MODE=memory and MODE=local."""

    kind = "direct"

    def __init__(self, processor, settings) -> None:
        self.processor = processor
        self.settings = settings
        self._queue: asyncio.Queue = asyncio.Queue()
        self._task: Optional[asyncio.Task] = None
        self._closed = False

    @property
    def connected(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> None:
        self._closed = False
        self._task = asyncio.create_task(self._run(), name="direct-event-bus")

    async def stop(self) -> None:
        self._closed = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def publish(self, event: dict) -> ApplyResult:
        if self._closed or self._task is None:
            raise ApiError("SERVICE_UNAVAILABLE", message="event bus is not running")
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        await self._queue.put((event, future))
        try:
            return await asyncio.wait_for(future, timeout=self.settings.apply_timeout_seconds)
        except asyncio.TimeoutError:
            raise ApiError(
                "SERVICE_UNAVAILABLE",
                message="event was queued but not applied in time",
                details={"timeout_seconds": self.settings.apply_timeout_seconds},
            ) from None

    async def _run(self) -> None:
        while True:
            event, future = await self._queue.get()
            try:
                result = await self.processor.apply(event)
                if not future.done():
                    future.set_result(result)
            except ApiError as exc:
                if not future.done():
                    future.set_exception(exc)
            except Exception as exc:  # pragma: no cover
                log.exception("apply failed for %s", event.get("event_id"))
                if not future.done():
                    future.set_exception(ApiError("INTERNAL_ERROR", message=str(exc)))
            finally:
                self._queue.task_done()


class KafkaBus:
    """aiokafka producer used by MODE=full."""

    kind = "kafka"

    def __init__(self, settings) -> None:
        self.settings = settings
        self._producer = None

    @property
    def connected(self) -> bool:
        return self._producer is not None

    async def start(self) -> None:
        from aiokafka import AIOKafkaProducer

        try:
            self._producer = AIOKafkaProducer(
                bootstrap_servers=self.settings.kafka_bootstrap,
                acks="all",
                enable_idempotence=True,
                compression_type="lz4",
                key_serializer=lambda key: str(key).encode(),
                value_serializer=lambda value: orjson.dumps(value),
                request_timeout_ms=10_000,
            )
            await asyncio.wait_for(
                self._producer.start(), timeout=self.settings.kafka_start_timeout_seconds
            )
            log.info("kafka producer ready on %s", self.settings.kafka_bootstrap)
        except Exception:
            log.exception(
                "kafka producer failed to start within %ss; publishes will retry",
                self.settings.kafka_start_timeout_seconds,
            )
            if self._producer is not None:
                try:
                    await self._producer.stop()
                except Exception:  # pragma: no cover
                    pass
            self._producer = None

    async def stop(self) -> None:
        if self._producer is not None:
            try:
                await self._producer.stop()
            finally:
                self._producer = None

    async def publish(self, event: dict) -> None:
        if self._producer is None:
            await self.start()
        if self._producer is None:
            raise ApiError(
                "SERVICE_UNAVAILABLE",
                message="kafka is not reachable",
                details={"bootstrap": self.settings.kafka_bootstrap},
            )
        await self._producer.send_and_wait(
            self.settings.kafka_topic, value=event, key=event["match_id"]
        )
        return None


def make_bus(settings, processor):
    if settings.kafka_enabled:
        return KafkaBus(settings)
    return DirectBus(processor, settings)
