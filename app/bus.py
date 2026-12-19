"""Publishing validated events.

``full`` mode publishes to Kafka (topic ``match_updates``, key = ``match_id``).
``local`` and ``memory`` mode hand the event straight to the processor, so the
API works without a broker; the processing rules are identical either way.
"""

from __future__ import annotations

import asyncio
import json
import logging

from .errors import ApiError

log = logging.getLogger("app.bus")


def encode(event: dict) -> bytes:
    """Event JSON as the contract defines it: absent fields are left out."""
    return json.dumps(
        {key: value for key, value in event.items() if value is not None},
        separators=(",", ":"),
    ).encode("utf-8")


class InlineBus:
    """No Kafka: apply the event in the API process."""

    connected = True

    def __init__(self, processor) -> None:
        self.processor = processor

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def healthy(self) -> bool:
        return True

    async def probe(self) -> bool:
        return True

    async def publish(self, event: dict) -> None:
        await self.processor.apply(event)

    async def publish_batch(self, events: list[dict]) -> None:
        for event in events:
            await self.processor.apply(event)


class KafkaBus:
    """Kafka producer: key = match_id so one match stays in one partition."""

    def __init__(self, settings) -> None:
        self.settings = settings
        self.producer = None
        self._lock = asyncio.Lock()
        self.connected = False

    async def start(self) -> None:
        await self._ensure()

    async def _ensure(self) -> None:
        if self.producer is not None and self.connected:
            return
        async with self._lock:
            if self.producer is not None and self.connected:
                return
            from aiokafka import AIOKafkaProducer

            producer = AIOKafkaProducer(
                bootstrap_servers=self.settings.kafka_bootstrap,
                acks=1,
                linger_ms=5,
                compression_type="lz4",
                enable_idempotence=False,
                request_timeout_ms=10000,
            )
            try:
                await producer.start()
            except Exception as exc:
                self.connected = False
                log.warning("kafka producer unavailable: %s", exc)
                raise ApiError("UNAVAILABLE", "kafka unavailable")
            self.producer = producer
            self.connected = True

    async def stop(self) -> None:
        if self.producer is not None:
            try:
                await self.producer.stop()
            except Exception:  # pragma: no cover
                pass
            self.producer = None
            self.connected = False

    async def healthy(self) -> bool:
        return self.producer is not None and self.connected

    async def probe(self) -> bool:
        try:
            await self._ensure()
        except ApiError:
            return False
        return True

    async def publish(self, event: dict) -> None:
        await self._ensure()
        payload = encode(event)
        try:
            await self.producer.send_and_wait(
                self.settings.kafka_topic,
                value=payload,
                key=str(event["match_id"]).encode("utf-8"),
            )
        except Exception as exc:
            self.connected = False
            raise ApiError("UNAVAILABLE", f"kafka publish failed: {exc.__class__.__name__}")

    async def publish_batch(self, events: list[dict]) -> None:
        if not events:
            return
        await self._ensure()
        futures = []
        try:
            for event in events:
                payload = encode(event)
                futures.append(
                    await self.producer.send(
                        self.settings.kafka_topic,
                        value=payload,
                        key=str(event["match_id"]).encode("utf-8"),
                    )
                )
            await asyncio.gather(*futures)
        except Exception as exc:
            self.connected = False
            raise ApiError("UNAVAILABLE", f"kafka publish failed: {exc.__class__.__name__}")


def make_bus(settings, processor):
    if settings.kafka_enabled:
        return KafkaBus(settings)
    return InlineBus(processor)
