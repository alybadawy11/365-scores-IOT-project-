"""Runtime configuration, read from environment variables.

MODE selects the wiring (see README):
  memory - fakeredis + in-process event queue, no Kafka, no PostgreSQL
  local  - real Redis and PostgreSQL, no Kafka (events applied in-process)
  full   - Kafka + Redis + PostgreSQL (the docker compose default)
"""

from __future__ import annotations

import os

MODES = ("memory", "local", "full")


def _env(name: str, default=None):
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return default
    return value.strip()


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from None


def _env_float(name: str, default: float) -> float:
    raw = _env(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        raise ValueError(f"{name} must be a number, got {raw!r}") from None


class Settings:
    """All knobs in one object, built once per process."""

    def __init__(self) -> None:
        mode = (_env("MODE", "full") or "full").lower()
        if mode not in MODES:
            raise ValueError(f"MODE must be one of {MODES}, got {mode!r}")
        self.mode = mode

        self.kafka_bootstrap = _env("KAFKA_BOOTSTRAP", "localhost:19092")
        self.kafka_topic = _env("KAFKA_TOPIC", "match_updates")
        self.kafka_partitions = _env_int("KAFKA_PARTITIONS", 12)
        self.consumer_group = _env("CONSUMER_GROUP", "score-consumer")
        self.kafka_start_timeout_seconds = _env_float("KAFKA_START_TIMEOUT_SECONDS", 15.0)

        self.redis_url = _env("REDIS_URL", "redis://localhost:6379/0")
        self.database_url = _env("DATABASE_URL", None)
        if mode == "memory":
            # memory mode never talks to PostgreSQL
            self.database_url = None

        self.match_ttl_seconds = _env_int("MATCH_TTL_SECONDS", 3600)
        self.events_cap = _env_int("EVENTS_CAP", 1000)
        self.flush_interval_seconds = _env_float("FLUSH_INTERVAL_SECONDS", 1.0)
        self.flush_batch = _env_int("FLUSH_BATCH", 500)
        self.stream_poll_seconds = _env_float("STREAM_POLL_SECONDS", 0.5)
        self.stream_heartbeat_seconds = _env_float("STREAM_HEARTBEAT_SECONDS", 15.0)
        self.apply_timeout_seconds = _env_float("APPLY_TIMEOUT_SECONDS", 5.0)

    @property
    def kafka_enabled(self) -> bool:
        return self.mode == "full"

    @property
    def postgres_enabled(self) -> bool:
        return bool(self.database_url)

    def describe(self) -> dict:
        return {
            "mode": self.mode,
            "redis_url": self.redis_url if self.mode != "memory" else "fakeredis",
            "database_url": "set" if self.database_url else None,
            "kafka_bootstrap": self.kafka_bootstrap if self.kafka_enabled else None,
            "kafka_topic": self.kafka_topic if self.kafka_enabled else None,
            "match_ttl_seconds": self.match_ttl_seconds,
            "events_cap": self.events_cap,
        }


def load_settings() -> Settings:
    return Settings()
