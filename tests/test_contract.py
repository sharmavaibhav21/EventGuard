"""Contract: valid examples pass, every reason code is reachable, Spark agrees with Python."""
import copy
import json

import pytest

from producer import event_schema as s
from producer.validation import to_json, validate, validate_json

BASE = {
    "event_id": "9f1c2d3e-0000-4000-8000-000000000001",
    "schema_version": 1,
    "event_time": "2026-11-27T10:15:30.123Z",
    "produced_at": "2026-11-27T10:15:31.000Z",
    "venue_id": "VENUE_01",
    "zone_id": "GATE_A",
    "device_id": "GATE_A_TURNSTILE_1",
    "source_type": "gate",
    "event_type": "entry",
    "count_delta": 12,
    "queue_length": None,
    "wait_seconds": None,
    "occupancy": None,
    "is_synthetic": True,
}

VALID = {
    "gate_entry": {},
    "gate_exit": {"event_type": "exit"},
    "food_queue": {"zone_id": "FOOD_1", "source_type": "food_court", "event_type": "queue_sample",
                   "count_delta": None, "queue_length": 34, "wait_seconds": 850.5},
    "food_order": {"zone_id": "FOOD_2", "source_type": "food_court", "event_type": "order", "count_delta": 2},
    "parking_in": {"zone_id": "PARK_N", "source_type": "parking", "event_type": "vehicle_in", "count_delta": 3},
    "parking_out": {"zone_id": "PARK_S", "source_type": "parking", "event_type": "vehicle_out", "count_delta": 1},
    "parking_occ": {"zone_id": "PARK_S", "source_type": "parking", "event_type": "occupancy_sample",
                    "count_delta": None, "occupancy": 120},
    "cv_occ": {"zone_id": "STAGE_MAIN", "source_type": "cv_camera", "event_type": "occupancy_sample",
               "count_delta": None, "occupancy": 83},
    "zero_count": {"count_delta": 0},
    "max_count": {"count_delta": 500},
    "missing_optional_keys": {"__drop__": ["queue_length", "wait_seconds", "occupancy"]},
    "extra_unknown_field_ok": {"firmware": "1.2"},
    "event_time_4min_after_produced": {"event_time": "2026-11-27T10:19:30.999Z"},
}

INVALID = {
    "no_event_id": ({"__drop__": ["event_id"]}, "MISSING_FIELD"),
    "null_zone": ({"zone_id": None}, "MISSING_FIELD"),
    "count_missing_for_entry": ({"count_delta": None}, "MISSING_FIELD"),
    "schema_version_str": ({"schema_version": "1"}, "BAD_TYPE"),
    "count_as_string": ({"count_delta": "12"}, "BAD_TYPE"),
    "count_as_float": ({"count_delta": 1.5}, "BAD_TYPE"),
    "count_as_bool": ({"count_delta": True}, "BAD_TYPE"),
    "synthetic_as_str": ({"is_synthetic": "true"}, "BAD_TYPE"),
    "event_id_spaces": ({"event_id": "has space"}, "BAD_TYPE"),
    "schema_v2": ({"schema_version": 2}, "UNSUPPORTED_SCHEMA_VERSION"),
    "ts_no_millis": ({"event_time": "2026-11-27T10:15:30Z"}, "BAD_TIMESTAMP"),
    "ts_offset": ({"event_time": "2026-11-27T10:15:30.000+05:30"}, "BAD_TIMESTAMP"),
    "ts_garbage": ({"event_time": "27/11/2026 10:00"}, "BAD_TIMESTAMP"),
    "ts_feb30": ({"event_time": "2026-02-30T10:15:30.000Z"}, "BAD_TIMESTAMP"),
    "future": ({"event_time": "2026-11-27T10:20:31.001Z"}, "FUTURE_TIMESTAMP"),
    "unknown_zone": ({"zone_id": "GATE_Z"}, "UNKNOWN_ZONE"),
    "bad_source_enum": ({"source_type": "drone"}, "BAD_ENUM"),
    "bad_event_enum": ({"event_type": "teleport"}, "BAD_ENUM"),
    "zone_source_mismatch": ({"source_type": "parking"}, "INCOMPATIBLE_TYPE"),
    "event_not_allowed_for_source": ({"event_type": "vehicle_in"}, "INCOMPATIBLE_TYPE"),
    "extra_metric": ({"queue_length": 3}, "INCOMPATIBLE_TYPE"),
    "negative": ({"count_delta": -5}, "NEGATIVE_VALUE"),
    "too_big": ({"count_delta": 501}, "OUT_OF_RANGE"),
    "wait_too_big": ({"zone_id": "FOOD_1", "source_type": "food_court", "event_type": "queue_sample",
                      "count_delta": None, "queue_length": 3, "wait_seconds": 7200.5}, "OUT_OF_RANGE"),
}


def build(patch):
    e = copy.deepcopy(BASE)
    for k in patch.get("__drop__", []):
        e.pop(k, None)
    e.update({k: v for k, v in patch.items() if k != "__drop__"})
    return e


@pytest.mark.parametrize("name", sorted(VALID))
def test_valid_events_pass(name):
    assert validate(build(VALID[name])) is None


@pytest.mark.parametrize("name", sorted(INVALID))
def test_invalid_events_get_reason_code(name):
    patch, code = INVALID[name]
    result = validate(build(patch))
    assert result is not None and result[0] == code, result


def test_malformed_json():
    assert validate_json('{"event_id": "x", ')[0] == "MALFORMED_JSON"
    assert validate_json("[1,2]")[0] == "MALFORMED_JSON"
    assert validate_json(None)[0] == "MALFORMED_JSON"
    assert validate_json("NaN")[0] == "MALFORMED_JSON"


def test_every_reason_code_is_covered():
    covered = {code for _, code in INVALID.values()} | {"MALFORMED_JSON"}
    assert covered == set(s.REASON_CODES)


def test_timestamp_round_trip():
    t = s.parse_ts("2026-11-27T10:15:30.123Z")
    assert s.format_ts(t) == "2026-11-27T10:15:30.123Z"


def test_canonical_json_is_stable():
    e = build({})
    assert to_json(e) == to_json(json.loads(to_json(e)))


# ---------- Python and Spark must agree on every case ----------
def test_spark_validation_matches_python(spark):
    from jobs.shared_transformations import validated

    cases = [to_json(build(p)) for p in VALID.values()]
    cases += [to_json(build(p)) for p, _ in INVALID.values()]
    cases += ['{"event_id": "x", ', "[1,2]", ""]
    expected = [(validate_json(c) or (None, None))[0] for c in cases]
    df = spark.createDataFrame([(i, c) for i, c in enumerate(cases)], "i int, value string")
    got = {r["i"]: r["reject_reason"] for r in validated(df).select("i", "reject_reason").collect()}
    assert [got[i] for i in range(len(cases))] == expected


# ---------- review fixes ----------
def test_future_relative_to_receive_time_is_rejected():
    """Both timestamps in 2099: consistent with each other, but far ahead of when the
    record arrived. Without received_at this would poison the stream watermark."""
    from datetime import datetime, timezone
    e = build({"event_time": "2099-01-01T00:00:00.000Z", "produced_at": "2099-01-01T00:00:00.000Z"})
    assert validate(e) is None  # batch view: only the self-consistent check (deterministic reruns)
    got = validate(e, received_at=datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc))
    assert got[0] == "FUTURE_TIMESTAMP"


def test_trailing_newline_in_ids_and_timestamps_is_rejected():
    assert validate(build({"event_id": "abc\n"}))[0] == "BAD_TYPE"
    assert validate(build({"event_time": "2026-11-27T10:15:30.123Z\n"}))[0] == "BAD_TIMESTAMP"


def test_spark_uses_kafka_timestamp_as_receive_time(spark):
    from datetime import datetime
    from jobs.shared_transformations import validated
    e = to_json(build({"event_time": "2099-01-01T00:00:00.000Z", "produced_at": "2099-01-01T00:00:00.000Z"}))
    df = spark.createDataFrame([(e, datetime(2026, 11, 27, 10, 0))], "value string, timestamp timestamp")
    assert validated(df, received_col="timestamp").collect()[0]["reject_reason"] == "FUTURE_TIMESTAMP"
    assert validated(df).collect()[0]["reject_reason"] is None
