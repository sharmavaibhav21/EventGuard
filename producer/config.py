"""Producer configuration, read from environment variables (see .env.example)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _f(name: str, default: str) -> float:
    return float(os.environ.get(name, default))


def _i(name: str, default: str) -> int:
    return int(os.environ.get(name, default))


def _s(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


@dataclass
class ProducerConfig:
    events_per_second: float = field(default_factory=lambda: _f("EVENTS_PER_SECOND", "50"))
    duplicate_rate: float = field(default_factory=lambda: _f("DUPLICATE_RATE", "0.02"))
    late_event_rate: float = field(default_factory=lambda: _f("LATE_EVENT_RATE", "0.01"))
    out_of_order_rate: float = field(default_factory=lambda: _f("OUT_OF_ORDER_RATE", "0.05"))
    invalid_rate: float = field(default_factory=lambda: _f("INVALID_RATE", "0.01"))
    max_lateness_seconds: int = field(default_factory=lambda: _i("MAX_LATENESS_SECONDS", "600"))
    watermark_seconds: int = field(default_factory=lambda: _i("WATERMARK_SECONDS", "120"))
    duration_seconds: int = field(default_factory=lambda: _i("DURATION_SECONDS", "0"))  # 0 = forever
    seed: str = field(default_factory=lambda: _s("SEED"))

    venue_id: str = field(default_factory=lambda: _s("VENUE_ID", "VENUE_01"))
    producer_id: str = field(default_factory=lambda: _s("PRODUCER_ID", "producer-01"))
    show_start_offset_min: float = field(default_factory=lambda: _f("SHOW_START_OFFSET_MIN", "10"))
    show_duration_min: float = field(default_factory=lambda: _f("SHOW_DURATION_MIN", "40"))

    kafka_bootstrap: str = field(default_factory=lambda: _s("KAFKA_BOOTSTRAP", "kafka:9092"))
    topic: str = field(default_factory=lambda: _s("TOPIC", "eventguard-events"))
    dlq_topic: str = field(default_factory=lambda: _s("DLQ_TOPIC", "eventguard-dlq"))

    s3_bucket: str = field(default_factory=lambda: _s("S3_BUCKET"))
    s3_prefix: str = field(default_factory=lambda: _s("S3_PREFIX", "raw/events"))
    s3_endpoint_url: str = field(default_factory=lambda: _s("S3_ENDPOINT_URL"))  # empty = AWS
    aws_region: str = field(default_factory=lambda: _s("AWS_REGION", "us-east-1"))
    s3_flush_seconds: int = field(default_factory=lambda: _i("S3_FLUSH_SECONDS", "60"))
    s3_flush_max_events: int = field(default_factory=lambda: _i("S3_FLUSH_MAX_EVENTS", "5000"))

    spool_dir: str = field(default_factory=lambda: _s("SPOOL_DIR", "/data/spool"))
    pg_dsn: str = field(default_factory=lambda: _s("PG_DSN"))  # optional: producer metrics to Postgres
    metrics_interval_seconds: int = field(default_factory=lambda: _i("METRICS_INTERVAL_SECONDS", "10"))

    def validate(self) -> None:
        for name in ("duplicate_rate", "late_event_rate", "out_of_order_rate", "invalid_rate"):
            v = getattr(self, name)
            if not 0.0 <= v <= 1.0:
                raise ValueError(f"{name} must be between 0 and 1, got {v}")
        if self.duplicate_rate + self.late_event_rate + self.out_of_order_rate + self.invalid_rate > 1:
            raise ValueError("injection rates must add up to at most 1")
        if self.events_per_second <= 0:
            raise ValueError("EVENTS_PER_SECOND must be > 0")
        if self.max_lateness_seconds <= self.watermark_seconds + 30:
            raise ValueError("MAX_LATENESS_SECONDS must exceed WATERMARK_SECONDS + 30 "
                             "so late events really fall behind the watermark")
        if not self.s3_bucket:
            raise ValueError("S3_BUCKET is required")
