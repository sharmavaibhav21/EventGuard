"""Contract validation shared by the producer, the stream job and the batch job.

The Spark jobs call validate_json() through a UDF, so all three layers reject
exactly the same records with exactly the same reason codes.
"""
from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Optional, Tuple

from producer import event_schema as s

_TS_RE = re.compile(s.TIMESTAMP_REGEX)
_ID_RE = re.compile(r"^[A-Za-z0-9_.:\-]+$")

# (reason_code, detail) on failure, None on success
Rejection = Optional[Tuple[str, str]]


def _is_int(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _is_number(v) -> bool:
    return (isinstance(v, (int, float))) and not isinstance(v, bool) and v == v  # v == v rejects NaN


def validate(event, received_at: datetime | None = None) -> Rejection:
    """Return None if the event satisfies the contract, else (reason_code, detail).

    received_at: when the pipeline received the record (producer clock / Kafka timestamp).
    If given, event_time may not be more than MAX_FUTURE_SKEW_SECONDS ahead of it either;
    otherwise a source that lies about BOTH timestamps could push the stream watermark into
    the future. The batch layer leaves it out so reruns stay deterministic."""
    if not isinstance(event, dict):
        return ("MALFORMED_JSON", "payload is not a JSON object")

    for field in s.REQUIRED_FIELDS:
        if event.get(field) is None:
            return ("MISSING_FIELD", f"{field} is required")

    # --- types ---
    for field in ("event_id", "event_time", "produced_at", "venue_id", "zone_id",
                  "device_id", "source_type", "event_type"):
        if not isinstance(event[field], str) or event[field] == "":
            return ("BAD_TYPE", f"{field} must be a non-empty string")
    for field in ("event_id", "venue_id", "device_id"):
        if len(event[field]) > s.MAX_ID_LENGTH or not _ID_RE.fullmatch(event[field]):
            return ("BAD_TYPE", f"{field} must be <= {s.MAX_ID_LENGTH} chars of [A-Za-z0-9_.:-]")
    if not _is_int(event["schema_version"]):
        return ("BAD_TYPE", "schema_version must be an integer")
    if not isinstance(event["is_synthetic"], bool):
        return ("BAD_TYPE", "is_synthetic must be a boolean")
    for field in ("count_delta", "queue_length", "occupancy"):
        v = event.get(field)
        if v is not None and not _is_int(v):
            return ("BAD_TYPE", f"{field} must be an integer or null")
    v = event.get("wait_seconds")
    if v is not None and not _is_number(v):
        return ("BAD_TYPE", "wait_seconds must be a number or null")

    if event["schema_version"] not in s.SUPPORTED_SCHEMA_VERSIONS:
        return ("UNSUPPORTED_SCHEMA_VERSION", f"schema_version {event['schema_version']} not supported")

    # --- timestamps ---
    parsed = {}
    for field in ("event_time", "produced_at"):
        value = event[field]
        if not _TS_RE.fullmatch(value):
            return ("BAD_TIMESTAMP", f"{field} must look like 2026-11-27T10:15:30.123Z")
        try:
            parsed[field] = s.parse_ts(value)
        except ValueError:
            return ("BAD_TIMESTAMP", f"{field} is not a real date/time")
    skew = (parsed["event_time"] - parsed["produced_at"]).total_seconds()
    if skew > s.MAX_FUTURE_SKEW_SECONDS:
        return ("FUTURE_TIMESTAMP", f"event_time is {skew:.0f}s after produced_at")
    if received_at is not None:
        ahead = (parsed["event_time"] - received_at).total_seconds()
        if ahead > s.MAX_FUTURE_SKEW_SECONDS:
            return ("FUTURE_TIMESTAMP", f"event_time is {ahead:.0f}s after it was received")

    # --- enums and compatibility ---
    zone = event["zone_id"]
    if zone not in s.ZONES:
        return ("UNKNOWN_ZONE", f"zone_id {zone} is not a known zone")
    if event["source_type"] not in s.SOURCE_TYPES:
        return ("BAD_ENUM", f"source_type {event['source_type']} is not allowed")
    if event["event_type"] not in s.EVENT_TYPES:
        return ("BAD_ENUM", f"event_type {event['event_type']} is not allowed")
    if s.ZONES[zone] != event["source_type"]:
        return ("INCOMPATIBLE_TYPE", f"zone {zone} only accepts source_type {s.ZONES[zone]}")
    if event["event_type"] not in s.EVENT_TYPES_BY_SOURCE[event["source_type"]]:
        return ("INCOMPATIBLE_TYPE", f"{event['source_type']} cannot emit {event['event_type']}")
    required = s.REQUIRED_METRICS[event["event_type"]]
    for field in s.METRIC_FIELDS:
        present = event.get(field) is not None
        if field in required and not present:
            return ("MISSING_FIELD", f"{event['event_type']} requires {field}")
        if field not in required and present:
            return ("INCOMPATIBLE_TYPE", f"{event['event_type']} must not set {field}")

    # --- ranges ---
    for field in required:
        v = event[field]
        if v < 0:
            return ("NEGATIVE_VALUE", f"{field}={v} is negative")
        if v > s.METRIC_MAX[field]:
            return ("OUT_OF_RANGE", f"{field}={v} is above {s.METRIC_MAX[field]}")

    return None


def validate_json(raw, received_at: datetime | None = None) -> Rejection:
    """Validate a raw JSON string (what Kafka and S3 carry)."""
    if raw is None:
        return ("MALFORMED_JSON", "empty payload")
    try:
        event = json.loads(raw)
    except (ValueError, TypeError) as exc:
        return ("MALFORMED_JSON", f"not valid JSON: {str(exc)[:120]}")
    return validate(event, received_at)


def to_json(event: dict) -> str:
    """Canonical serialisation used for Kafka values and S3 lines."""
    return json.dumps(event, separators=(",", ":"), sort_keys=True)
