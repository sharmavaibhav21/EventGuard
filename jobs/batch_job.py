"""Batch layer: recompute exact aggregates from the S3 raw archive and move the merge boundary.

Range rule (all minute-aligned, UTC):
  end   = floor(now - BATCH_SAFETY_LAG_SECONDS, BATCH_ALIGN_MINUTES)
  start = first run : end - BATCH_INITIAL_LOOKBACK_MINUTES
          later runs: min(previous boundary, end - BATCH_LOOKBACK_MINUTES)
So every run starts at or before the previous boundary (no gap) and re-reads a lookback
window, which is how late events that reached S3 after the last run get counted.

Steps: read dt/hr partitions touching [start, end) -> validate (shared validator) ->
parse (explicit schema) -> keep event_time in [start, end) -> exact dedupe (row_number) ->
aggregate() (same function as the speed layer) -> one Postgres transaction that replaces
the range and advances merge_boundary. Rerunning over the same input gives identical rows.

Run:
  spark-submit jobs/batch_job.py                      # scheduled behaviour
  spark-submit jobs/batch_job.py --start 2026-11-27T10:00:00Z --end 2026-11-27T11:00:00Z
"""
from __future__ import annotations

import argparse
import hashlib
import logging
import os
import time
import uuid
from datetime import datetime, timedelta, timezone

from jobs import shared_schema as S  # first: forces UTC
from jobs import pg_writer
from jobs.shared_transformations import aggregate, dedupe_batch, parse_valid, spark_session, validated
from producer import jsonlog
from pyspark.sql import functions as F

log = logging.getLogger("eventguard.batch_job")


def env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, str(default)))


def floor_to(dt: datetime, minutes: int) -> datetime:
    step = minutes * 60
    return datetime.fromtimestamp(int(dt.timestamp()) // step * step, timezone.utc)


def parse_arg_ts(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt = dt.astimezone(timezone.utc)
    if dt.second or dt.microsecond:
        raise ValueError(f"{value} must be minute-aligned")
    return dt


def compute_range(now: datetime, prev_boundary: datetime | None, *, align_minutes: int,
                  safety_lag_seconds: int, lookback_minutes: int, initial_lookback_minutes: int):
    end = floor_to(now - timedelta(seconds=safety_lag_seconds), align_minutes)
    if prev_boundary is None:
        start = end - timedelta(minutes=initial_lookback_minutes)
    else:
        start = min(prev_boundary, end - timedelta(minutes=lookback_minutes))
    return start, end


def hour_partitions(base: str, start: datetime, end: datetime) -> list[str]:
    out, h = [], start.replace(minute=0, second=0, microsecond=0)
    while h < end:
        out.append(f"{base.rstrip('/')}/dt={h:%Y-%m-%d}/hr={h:%H}")
        h += timedelta(hours=1)
    return out


def existing_paths(spark, paths: list[str]) -> list[str]:
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    keep = []
    for p in paths:
        hp = jvm.org.apache.hadoop.fs.Path(p)
        if hp.getFileSystem(conf).exists(hp):
            keep.append(p)
    return keep


def compute(spark, raw_base: str, start: datetime, end: datetime):
    """Returns (aggregate_rows, rejected_rows, stats). No Postgres here: unit-testable."""
    paths = existing_paths(spark, hour_partitions(raw_base, start, end))
    stats = {"partitions_read": len(paths), "rows_in": 0, "rows_invalid": 0, "rows_valid": 0,
             "rows_out_of_range": 0, "rows_duplicate": 0, "rows_out": 0}
    if not paths:
        return [], [], stats

    raw = spark.read.option("pathGlobFilter", "*.jsonl").text(paths)
    v = validated(raw).persist()
    try:
        invalid = v.where(F.col("reject_reason").isNotNull()).select("value", "reject_reason", "reject_detail").collect()
        parsed = parse_valid(v)
        start_ts, end_ts = F.lit(start).cast("timestamp"), F.lit(end).cast("timestamp")
        in_range = parsed.where((F.col("event_time") >= start_ts) & (F.col("event_time") < end_ts)).persist()
        deduped = dedupe_batch(in_range)
        agg_rows = aggregate(deduped).orderBy(*S.KEY_COLUMNS).collect()

        stats["rows_in"] = v.count()
        stats["rows_invalid"] = len(invalid)
        stats["rows_valid"] = stats["rows_in"] - stats["rows_invalid"]
        n_in_range = in_range.count()
        stats["rows_out_of_range"] = stats["rows_valid"] - n_in_range
        stats["rows_duplicate"] = n_in_range - deduped.count()
        stats["rows_out"] = len(agg_rows)
        in_range.unpersist()
    finally:
        v.unpersist()

    now = datetime.now(timezone.utc)
    rejected = [("batch:" + hashlib.sha256(r["value"].encode("utf-8", "replace")).hexdigest(), "batch_job",
                 r["reject_reason"], r["reject_detail"], None, r["value"], now) for r in invalid]
    return agg_rows, rejected, stats


def run(spark, dsn: str, raw_base: str, start: datetime | None = None, end: datetime | None = None,
        now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    run_id = f"batch-{now:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    conn = pg_writer.connect(dsn)
    try:
        if start is None or end is None:
            prev = pg_writer.get_boundary(conn)
            start, end = compute_range(
                now, prev[1] if prev else None,
                align_minutes=env_int("BATCH_ALIGN_MINUTES", 60),
                safety_lag_seconds=env_int("BATCH_SAFETY_LAG_SECONDS", 300),
                lookback_minutes=env_int("BATCH_LOOKBACK_MINUTES", 180),
                initial_lookback_minutes=env_int("BATCH_INITIAL_LOOKBACK_MINUTES", 1440))
        pg_writer.run_started(conn, run_id, "batch_job", S.JOB_VERSION,
                              {"raw_base": raw_base, "range": [start.isoformat(), end.isoformat()]})
        if start >= end:
            pg_writer.run_finished(conn, run_id, "SKIPPED", covered_start=start, covered_end=end,
                                   details={"reason": "empty range"})
            return {"run_id": run_id, "status": "SKIPPED"}
        t0 = time.monotonic()
        try:
            rows, rejected, stats = compute(spark, raw_base, start, end)
            if stats["rows_in"] == 0:
                speed_events = pg_writer.speed_event_count(conn, start, end)
                if speed_events:
                    # S3 empty for a range the speed layer saw data in: wrong bucket/prefix,
                    # expired credentials or uploads still spooled. Replacing would wipe good
                    # numbers, so fail and leave the boundary where it is.
                    raise RuntimeError(f"no raw events in S3 for [{start}, {end}) but the speed layer "
                                       f"counted {speed_events}; refusing to replace the range")
            boundary = pg_writer.replace_batch_range(conn, start, end, rows, run_id)  # commits
        except Exception as exc:
            conn.rollback()
            pg_writer.run_finished(conn, run_id, "FAILED", covered_start=start, covered_end=end,
                                   error=str(exc)[:4000])
            log.error({"msg": "batch_failed", "run_id": run_id, "error": str(exc)[:2000]})
            raise
        # The batch result and boundary are committed. What follows is bookkeeping: a failure
        # here is logged and recorded but does not turn a successful run into a failed one.
        followup_errors = []
        for name, step in (
            ("rejected_events", lambda: pg_writer.insert_rejected(conn, rejected)),
            ("quality_metrics", lambda: pg_writer.upsert_metrics(conn, "batch", run_id, {
                "received": stats["rows_in"], "valid": stats["rows_valid"], "invalid": stats["rows_invalid"],
                "duplicates": stats["rows_duplicate"], "out_of_range": stats["rows_out_of_range"],
                "windows_written": stats["rows_out"], "partitions_read": stats["partitions_read"],
            }, start, end)),
            ("alerts", lambda: pg_writer.refresh_alerts(conn)),
        ):
            try:
                step()
            except Exception as exc:
                conn.rollback()
                followup_errors.append(f"{name}: {str(exc)[:300]}")
                log.warning({"msg": "batch_followup_failed", "step": name, "error": str(exc)[:500]})
        result = {"run_id": run_id, "status": "SUCCESS", "start": start, "end": end,
                  "duration_s": round(time.monotonic() - t0, 1), **stats,
                  "coverage_start": boundary["coverage_start"], "merge_boundary": boundary["boundary"],
                  "boundary_advanced": boundary["advanced"], "followup_errors": followup_errors}
        pg_writer.run_finished(conn, run_id, "SUCCESS", covered_start=start, covered_end=end,
                               rows_in=stats["rows_in"], rows_valid=stats["rows_valid"],
                               rows_invalid=stats["rows_invalid"], rows_duplicate=stats["rows_duplicate"],
                               rows_out=stats["rows_out"], details=result)
        log.info({"msg": "batch_done", **result})
        return result
    finally:
        conn.close()


def main(argv=None) -> int:
    jsonlog.setup()
    ap = argparse.ArgumentParser(description="EventGuard batch layer")
    ap.add_argument("--start", help="minute-aligned UTC start, e.g. 2026-11-27T10:00:00Z")
    ap.add_argument("--end", help="minute-aligned UTC end (exclusive)")
    args = ap.parse_args(argv)
    if bool(args.start) != bool(args.end):
        ap.error("--start and --end go together")
    dsn = os.environ.get("PG_DSN") or ap.error("PG_DSN is required")
    raw_base = os.environ.get("RAW_BASE_PATH") or \
        f"s3a://{os.environ['S3_BUCKET']}/{os.environ.get('S3_PREFIX', 'raw/events').strip('/')}"
    start = parse_arg_ts(args.start) if args.start else None
    end = parse_arg_ts(args.end) if args.end else None
    spark = spark_session("eventguard-batch")
    try:
        run(spark, dsn, raw_base, start, end)
    except Exception:
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
