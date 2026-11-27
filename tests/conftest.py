"""Shared pytest fixtures: a local Spark session and a throw-away Postgres schema.

Postgres tests need TEST_PG_DSN (scripts/run_tests.sh sets it to the Compose Postgres).
Each test gets a brand-new schema with db/init/*.sql applied, dropped afterwards.
"""
from __future__ import annotations

import json
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SQL_FILES = ["001_schema.sql", "002_views.sql", "003_metadata.sql"]


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers use the same interpreter
    from jobs.shared_transformations import spark_session

    s = spark_session("eventguard-tests", master="local[2]")
    yield s
    s.stop()


@pytest.fixture
def pg_dsn():
    dsn = os.environ.get("TEST_PG_DSN")
    if not dsn:
        pytest.skip("TEST_PG_DSN not set (run scripts/run_tests.sh)")
    import psycopg2

    schema = "t_" + uuid.uuid4().hex[:10]
    admin = psycopg2.connect(dsn)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {schema}")
        cur.execute(f"SET search_path TO {schema}")
        for f in SQL_FILES:
            cur.execute((ROOT / "db" / "init" / f).read_text())
    sep = "&" if "?" in dsn else "?"
    yield f"{dsn}{sep}options=-csearch_path%3D{schema}"
    with admin.cursor() as cur:
        cur.execute(f"DROP SCHEMA {schema} CASCADE")
    admin.close()


# ---------------------------------------------------------------- event helpers
T0 = datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc)


def ts(minutes: float = 0, seconds: float = 0) -> datetime:
    return T0 + timedelta(minutes=minutes, seconds=seconds)


def ev(event_id: str, at: datetime, zone="GATE_A", event_type="entry", produced=None, **metrics) -> dict:
    from producer.event_schema import ZONES, make_event

    defaults = {"entry": {"count_delta": 1}, "exit": {"count_delta": 1}, "order": {"count_delta": 1},
                "vehicle_in": {"count_delta": 1}, "vehicle_out": {"count_delta": 1},
                "queue_sample": {"queue_length": 10, "wait_seconds": 250.0},
                "occupancy_sample": {"occupancy": 100}}[event_type]
    defaults.update(metrics)
    return make_event(zone_id=zone, event_type=event_type, device_id="DEV_1", event_time=at,
                      produced_at=produced or at, venue_id="VENUE_01", event_id=event_id, **defaults)


def write_jsonl(path: Path, events, mtime: float | None = None) -> Path:
    from producer.validation import to_json

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join((e if isinstance(e, str) else to_json(e)) + "\n" for e in events))
    if mtime is not None:
        os.utime(path, (mtime, mtime))
    return path


def write_s3_layout(base: Path, events, name="part-test.jsonl") -> None:
    """Write events into dt=/hr= partitions by event_time, like the producer's S3 spool."""
    by_part = {}
    for e in events:
        t = e["event_time"] if isinstance(e, dict) else json.loads(e)["event_time"]
        by_part.setdefault(f"dt={t[:10]}/hr={t[11:13]}", []).append(e)
    for part, evs in by_part.items():
        write_jsonl(base / part / name, evs)


def run_stream_on_files(spark, files: list[Path], checkpoint: Path, source_dir: Path) -> dict:
    """Run the real speed pipeline over a file source, one file per micro-batch.
    Returns {key: row_dict} with the latest value per window (update mode semantics)."""
    from jobs.stream_job import speed_pipeline

    latest = {}

    def collect(df, _batch_id):
        for r in df.collect():
            d = r.asDict()
            latest[(d["window_start"], d["venue_id"], d["zone_id"], d["source_type"])] = d

    src = spark.readStream.option("maxFilesPerTrigger", 1).text(str(source_dir))
    q = (speed_pipeline(src).writeStream.outputMode("update")
         .option("checkpointLocation", str(checkpoint))
         .foreachBatch(collect).trigger(availableNow=True).start())
    q.awaitTermination()
    return latest


def rows_by_key(rows) -> dict:
    out = {}
    for r in rows:
        d = r.asDict() if hasattr(r, "asDict") else dict(r)
        out[(d["window_start"], d["venue_id"], d["zone_id"], d["source_type"])] = d
    return out
