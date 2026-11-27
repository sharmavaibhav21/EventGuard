"""Idempotent PostgreSQL writes for the speed and batch layers.

Speed  : INSERT ... ON CONFLICT (window_start, venue_id, zone_id, source_type) DO UPDATE.
         Spark's update mode always emits the FULL current value of a window, so
         overwriting is correct and a replayed micro-batch writes the same values again.
Batch  : one transaction that locks, deletes the recomputed range, inserts the new rows
         and moves the merge boundary. Re-running it gives an identical table.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import Json, execute_values

from jobs.shared_schema import AGG_COLUMNS

BATCH_LOCK_ID = 4243  # pg_advisory_xact_lock key for batch writes


def connect(dsn: str):
    conn = psycopg2.connect(dsn, connect_timeout=10)
    with conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
    conn.commit()
    return conn


def _utc(v):
    if isinstance(v, datetime) and v.tzinfo is None:
        return v.replace(tzinfo=timezone.utc)  # Spark gives naive UTC (TZ forced in shared_schema)
    return v


def _row_tuple(row) -> tuple:
    d = row.asDict() if hasattr(row, "asDict") else row
    return tuple(_utc(d[c]) for c in AGG_COLUMNS)


_COLS = ", ".join(AGG_COLUMNS)
_UPDATE = ", ".join(f"{c} = EXCLUDED.{c}" for c in AGG_COLUMNS if c not in
                    ("window_start", "venue_id", "zone_id", "source_type"))


def upsert_speed(conn, rows) -> int:
    values = [_row_tuple(r) for r in rows]
    if not values:
        return 0
    with conn.cursor() as cur:
        execute_values(cur, f"""
            INSERT INTO speed_aggregates ({_COLS}) VALUES %s
            ON CONFLICT (window_start, venue_id, zone_id, source_type)
            DO UPDATE SET {_UPDATE}, updated_at = now()""", values, page_size=1000)
    conn.commit()
    return len(values)


def replace_batch_range(conn, start: datetime, end: datetime, rows, run_id: str) -> dict:
    """Atomically replace batch_aggregates for windows starting in [start, end) and advance
    the merge boundary if the range is contiguous with what is already covered.
    Returns {"coverage_start", "boundary", "advanced"}."""
    values = [_row_tuple(r) for r in rows]
    for v in values:  # defensive: never write a window outside the range we own
        if not (start <= v[0] and v[1] <= end):
            raise ValueError(f"window {v[0]}..{v[1]} outside batch range {start}..{end}")
    with conn:  # one transaction: commit on success, rollback on any error
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (BATCH_LOCK_ID,))
            cur.execute("DELETE FROM batch_aggregates WHERE window_start >= %s AND window_start < %s",
                        (start, end))
            if values:
                execute_values(cur, f"INSERT INTO batch_aggregates ({_COLS}) VALUES %s",
                               values, page_size=1000)
            cur.execute("SELECT coverage_start, boundary FROM merge_boundary WHERE id = 1 FOR UPDATE")
            prev = cur.fetchone()
            if prev is None:
                cur.execute("""INSERT INTO merge_boundary (id, coverage_start, boundary, last_run_id)
                               VALUES (1, %s, %s, %s)""", (start, end, run_id))
                return {"coverage_start": start, "boundary": end, "advanced": True}
            cov, bnd = prev
            if start <= bnd and end >= cov:  # touches or overlaps the covered interval
                new_cov, new_bnd = min(cov, start), max(bnd, end)
                cur.execute("""UPDATE merge_boundary SET coverage_start = %s, boundary = %s,
                               last_run_id = %s, updated_at = now() WHERE id = 1""",
                            (new_cov, new_bnd, run_id))
                return {"coverage_start": new_cov, "boundary": new_bnd,
                        "advanced": (new_cov, new_bnd) != (cov, bnd)}
            # Disjoint range (manual run far away): data written, boundary untouched,
            # so the merged view keeps using speed there. No gap is ever created.
            return {"coverage_start": cov, "boundary": bnd, "advanced": False}


def speed_event_count(conn, start, end) -> int:
    with conn.cursor() as cur:
        cur.execute("""SELECT COALESCE(SUM(event_count), 0) FROM speed_aggregates
                       WHERE window_start >= %s AND window_start < %s""", (start, end))
        n = cur.fetchone()[0]
    conn.commit()
    return int(n)


def get_boundary(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT coverage_start, boundary FROM merge_boundary WHERE id = 1")
        row = cur.fetchone()
    conn.commit()
    return row


def insert_rejected(conn, rows) -> int:
    """rows: (rejection_id, stage, reason_code, detail, event_id, raw_payload, rejected_at)."""
    rows = [tuple(_utc(v) for v in r) for r in rows]
    if not rows:
        return 0
    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO rejected_events (rejection_id, stage, reason_code, detail, event_id,
                                         raw_payload, rejected_at)
            VALUES %s ON CONFLICT (rejection_id) DO NOTHING""", rows, page_size=1000)
    conn.commit()
    return len(rows)


def upsert_metrics(conn, job: str, run_id: str, metrics: dict, period_start=None, period_end=None) -> None:
    rows = [(job, run_id, k, int(v), _utc(period_start), _utc(period_end)) for k, v in metrics.items()]
    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO quality_metrics (job, run_id, metric_name, metric_value, period_start, period_end)
            VALUES %s ON CONFLICT (job, run_id, metric_name) DO UPDATE
            SET metric_value = EXCLUDED.metric_value, period_start = EXCLUDED.period_start,
                period_end = EXCLUDED.period_end, recorded_at = now()""", rows)
    conn.commit()


def refresh_alerts(conn, lookback: str = "6 hours") -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT refresh_alerts(%s::interval)", (lookback,))
        n = cur.fetchone()[0]
    conn.commit()
    return n


def run_started(conn, run_id: str, job: str, version: str, details: dict | None = None) -> None:
    with conn.cursor() as cur:
        if job == "stream_job":  # a previous stream run that died without saying goodbye
            cur.execute("""UPDATE processing_runs SET status = 'STOPPED', finished_at = COALESCE(last_heartbeat, now())
                           WHERE job = 'stream_job' AND status = 'RUNNING'""")
        cur.execute("""INSERT INTO processing_runs (run_id, job, job_version, status, last_heartbeat, details)
                       VALUES (%s, %s, %s, 'RUNNING', now(), %s)""",
                    (run_id, job, version, Json(details or {})))
    conn.commit()


def run_heartbeat(conn, run_id: str, rows_out_delta: int = 0, details: dict | None = None) -> None:
    with conn.cursor() as cur:
        cur.execute("""UPDATE processing_runs SET last_heartbeat = now(),
                              rows_out = COALESCE(rows_out, 0) + %s,
                              details = details || %s
                       WHERE run_id = %s""", (rows_out_delta, Json(details or {}), run_id))
    conn.commit()


def run_finished(conn, run_id: str, status: str, *, covered_start=None, covered_end=None,
                 rows_in=None, rows_valid=None, rows_invalid=None, rows_duplicate=None,
                 rows_out=None, error=None, details: dict | None = None) -> None:
    with conn.cursor() as cur:
        cur.execute("""UPDATE processing_runs SET status = %s, finished_at = now(), last_heartbeat = now(),
                              covered_start = %s, covered_end = %s, rows_in = %s, rows_valid = %s,
                              rows_invalid = %s, rows_duplicate = %s, rows_out = %s, error = %s,
                              details = details || %s
                       WHERE run_id = %s""",
                    (status, _utc(covered_start), _utc(covered_end), rows_in, rows_valid, rows_invalid,
                     rows_duplicate, rows_out, error, Json(json.loads(json.dumps(details or {}, default=str))),
                     run_id))
    conn.commit()
