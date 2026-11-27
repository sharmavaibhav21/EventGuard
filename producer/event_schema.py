"""EventGuard event contract (schema_version 1).

This module is the single source of truth for the contract. It is plain Python
(no third-party imports) so the producer, the CV adapter, the Spark stream job
and the Spark batch job can all import it. See docs/DATA_CONTRACT.md.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

SCHEMA_VERSION = 1
SUPPORTED_SCHEMA_VERSIONS = frozenset({1})

# Timestamps are always UTC, millisecond precision, "Z" suffix.
# Example: 2026-11-27T10:15:30.123Z
TIMESTAMP_REGEX = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$"
TIMESTAMP_FORMAT_PY = "%Y-%m-%dT%H:%M:%S.%f"  # used after stripping the trailing "Z"
TIMESTAMP_FORMAT_SPARK = "yyyy-MM-dd'T'HH:mm:ss.SSSX"

# An event may not claim to have happened more than this long after it was produced.
MAX_FUTURE_SKEW_SECONDS = 300

SOURCE_TYPES = frozenset({"gate", "food_court", "parking", "cv_camera"})
EVENT_TYPES = frozenset(
    {"entry", "exit", "queue_sample", "order", "vehicle_in", "vehicle_out", "occupancy_sample"}
)

# zone_id -> the only source_type allowed to report for that zone
ZONES = {
    "GATE_A": "gate",
    "GATE_B": "gate",
    "FOOD_1": "food_court",
    "FOOD_2": "food_court",
    "PARK_N": "parking",
    "PARK_S": "parking",
    "STAGE_MAIN": "cv_camera",
}

# source_type -> allowed event types
EVENT_TYPES_BY_SOURCE = {
    "gate": frozenset({"entry", "exit"}),
    "food_court": frozenset({"queue_sample", "order"}),
    "parking": frozenset({"vehicle_in", "vehicle_out", "occupancy_sample"}),
    "cv_camera": frozenset({"occupancy_sample"}),
}

METRIC_FIELDS = ("count_delta", "queue_length", "wait_seconds", "occupancy")

# event_type -> metric fields that MUST be set. Every other metric field MUST be null,
# so an aggregate never mixes unrelated measures.
REQUIRED_METRICS = {
    "entry": ("count_delta",),
    "exit": ("count_delta",),
    "order": ("count_delta",),
    "vehicle_in": ("count_delta",),
    "vehicle_out": ("count_delta",),
    "queue_sample": ("queue_length", "wait_seconds"),
    "occupancy_sample": ("occupancy",),
}

# Inclusive plausible ranges. Negative values get NEGATIVE_VALUE, values above max get OUT_OF_RANGE.
METRIC_MAX = {
    "count_delta": 500,  # people/vehicles/orders in one sensor reading
    "queue_length": 2000,  # people waiting
    "wait_seconds": 7200.0,  # two hours
    "occupancy": 100000,  # people or vehicles present
}

REQUIRED_FIELDS = (
    "event_id",
    "schema_version",
    "event_time",
    "produced_at",
    "venue_id",
    "zone_id",
    "device_id",
    "source_type",
    "event_type",
    "is_synthetic",
)
OPTIONAL_FIELDS = METRIC_FIELDS
ALL_FIELDS = REQUIRED_FIELDS + OPTIONAL_FIELDS

MAX_ID_LENGTH = 128

# Dead-letter reason codes, in the order validation checks them.
REASON_CODES = (
    "MALFORMED_JSON",
    "MISSING_FIELD",
    "BAD_TYPE",
    "UNSUPPORTED_SCHEMA_VERSION",
    "BAD_TIMESTAMP",
    "FUTURE_TIMESTAMP",
    "UNKNOWN_ZONE",
    "BAD_ENUM",
    "INCOMPATIBLE_TYPE",
    "NEGATIVE_VALUE",
    "OUT_OF_RANGE",
)


def format_ts(dt: datetime) -> str:
    """UTC datetime -> contract timestamp string (millisecond precision, Z)."""
    if dt.tzinfo is None:
        raise ValueError("format_ts needs a timezone-aware datetime")
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def parse_ts(value: str) -> datetime:
    """Contract timestamp string -> aware UTC datetime. Raises ValueError if malformed."""
    if not value.endswith("Z"):
        raise ValueError("timestamp must end with Z")
    return datetime.strptime(value[:-1], TIMESTAMP_FORMAT_PY).replace(tzinfo=timezone.utc)


def new_event_id() -> str:
    return str(uuid.uuid4())


def make_event(
    *,
    zone_id: str,
    event_type: str,
    device_id: str,
    event_time: datetime,
    produced_at: datetime,
    venue_id: str,
    count_delta: int | None = None,
    queue_length: int | None = None,
    wait_seconds: float | None = None,
    occupancy: int | None = None,
    is_synthetic: bool = True,
    event_id: str | None = None,
) -> dict:
    """Build a contract-shaped event dict. Does not validate; call validation.validate()."""
    return {
        "event_id": event_id or new_event_id(),
        "schema_version": SCHEMA_VERSION,
        "event_time": format_ts(event_time),
        "produced_at": format_ts(produced_at),
        "venue_id": venue_id,
        "zone_id": zone_id,
        "device_id": device_id,
        "source_type": ZONES.get(zone_id, "unknown"),
        "event_type": event_type,
        "count_delta": count_delta,
        "queue_length": queue_length,
        "wait_seconds": wait_seconds,
        "occupancy": occupancy,
        "is_synthetic": is_synthetic,
    }
