"""Runtime settings, read from the environment.

Modes
-----
full    Kafka + Redis + PostgreSQL (default; what docker-compose.yml runs)
local   Redis + PostgreSQL, no Kafka: the API applies events in-process
memory  fakeredis + in-process apply, no Kafka, no PostgreSQL (quick demo)
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Optional

MODES = ("full", "local", "memory")


def _int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError:
        return default


@dataclass(frozen=True)
class Settings:
    mode: str
    kafka_bootstrap: str
    kafka_topic: str
    consumer_group: str
    redis_url: str
    database_url: Optional[str]
    log_level: str
    flush_interval: float
    batch_max: int
    timeline_limit_max: int
    finished_ttl: int

    @property
    def kafka_enabled(self) -> bool:
        return self.mode == "full"

    @property
    def postgres_enabled(self) -> bool:
        return bool(self.database_url) and self.mode in ("full", "local")

    def describe(self) -> dict:
        return {
            "mode": self.mode,
            "kafka": self.kafka_bootstrap if self.kafka_enabled else "inline",
            "redis": self.redis_url,
            "postgres": "on" if self.postgres_enabled else "off",
            "topic": self.kafka_topic,
            "consumer_group": self.consumer_group,
        }


def load_settings() -> Settings:
    mode = (os.environ.get("MODE") or "full").strip().lower()
    if mode not in MODES:
        mode = "full"

    database_url = os.environ.get("DATABASE_URL") or None
    if mode == "memory":
        database_url = None

    return Settings(
        mode=mode,
        kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        kafka_topic=os.environ.get("KAFKA_TOPIC", "match_updates"),
        consumer_group=os.environ.get("KAFKA_CONSUMER_GROUP", "score-consumer"),
        redis_url=os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
        database_url=database_url,
        log_level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        flush_interval=_float("FLUSH_INTERVAL", 1.0),
        batch_max=_int("BATCH_MAX", 5000),
        timeline_limit_max=_int("TIMELINE_LIMIT_MAX", 1000),
        finished_ttl=_int("FINISHED_TTL", 24 * 3600),
    )
