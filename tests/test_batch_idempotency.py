"""Batch layer end to end on a local 'S3' folder: rerun gives identical tables,
late events are counted, duplicates removed, scheduled range rule has no gaps."""
from datetime import datetime, timedelta, timezone

from jobs import batch_job, pg_writer
from tests.conftest import ev, ts, write_s3_layout

TABLE_HASH = """SELECT md5(string_agg(t::text, '|' ORDER BY window_start, zone_id, source_type))
                FROM batch_aggregates t"""


def _q(dsn, sql):
    conn = pg_writer.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()
    finally:
        conn.close()


def _events():
    evs = [ev(f"e{i}", ts(seconds=i * 20), zone=("GATE_A", "GATE_B")[i % 2]) for i in range(30)]  # 10:00-10:09:40
    evs += [evs[3], evs[17]]                                                                       # duplicates
    evs.append(ev("late", ts(2, 5), produced=ts(9, 0)))                                            # late arrival
    evs.append(ev("next-hour", ts(61, 0)))                                                         # other partition
    bad = dict(ev("bad", ts(1, 0)), count_delta=-3)
    return evs, bad


def test_rerun_is_identical(spark, pg_dsn, tmp_path):
    evs, bad = _events()
    write_s3_layout(tmp_path / "raw", evs + [bad])
    base = "file://" + str(tmp_path / "raw")
    start, end = ts(0), ts(10)

    r1 = batch_job.run(spark, pg_dsn, base, start, end)
    h1 = _q(pg_dsn, TABLE_HASH)
    r2 = batch_job.run(spark, pg_dsn, base, start, end)
    h2 = _q(pg_dsn, TABLE_HASH)
    assert r1["status"] == r2["status"] == "SUCCESS"
    assert h1 == h2 and h1[0][0] is not None

    for r in (r1, r2):
        assert r["rows_duplicate"] == 2
        assert r["rows_invalid"] == 1
        assert r["partitions_read"] == 1            # only hr=10 is inside [10:00, 10:10)
    total = _q(pg_dsn, "SELECT SUM(event_count), SUM(total_entries) FROM batch_aggregates")[0]
    assert total == (31, 31)                         # 30 unique + 1 late, duplicates removed

    assert _q(pg_dsn, "SELECT coverage_start, boundary FROM merge_boundary") == [(start, end)]
    runs = _q(pg_dsn, "SELECT status, rows_duplicate FROM processing_runs WHERE job='batch_job'")
    assert runs == [("SUCCESS", 2), ("SUCCESS", 2)]
    assert _q(pg_dsn, "SELECT stage, reason_code FROM rejected_events") == [("batch_job", "NEGATIVE_VALUE")]


def test_rerun_after_new_late_data_corrects_only_that_window(spark, pg_dsn, tmp_path):
    evs, _ = _events()
    write_s3_layout(tmp_path / "raw", evs)
    base = "file://" + str(tmp_path / "raw")
    batch_job.run(spark, pg_dsn, base, ts(0), ts(10))
    before = dict(_q(pg_dsn, "SELECT window_start, SUM(event_count) FROM batch_aggregates GROUP BY 1"))
    # a very late event for 10:04 lands in S3 afterwards (e.g. spooled during a Kafka outage)
    write_s3_layout(tmp_path / "raw", [ev("very-late", ts(4, 30), produced=ts(30))], name="part-late.jsonl")
    batch_job.run(spark, pg_dsn, base, ts(0), ts(10))
    after = dict(_q(pg_dsn, "SELECT window_start, SUM(event_count) FROM batch_aggregates GROUP BY 1"))
    diff = {k: after[k] - before.get(k, 0) for k in after if after[k] != before.get(k, 0)}
    assert diff == {ts(4): 1}


def test_scheduled_mode_moves_boundary_without_gaps(spark, pg_dsn, tmp_path, monkeypatch):
    evs, _ = _events()
    write_s3_layout(tmp_path / "raw", evs)
    base = "file://" + str(tmp_path / "raw")
    monkeypatch.setenv("BATCH_ALIGN_MINUTES", "5")
    monkeypatch.setenv("BATCH_SAFETY_LAG_SECONDS", "60")
    monkeypatch.setenv("BATCH_LOOKBACK_MINUTES", "10")
    monkeypatch.setenv("BATCH_INITIAL_LOOKBACK_MINUTES", "30")

    r1 = batch_job.run(spark, pg_dsn, base, now=ts(7, 30))   # end = floor(10:06:30, 5) = 10:05
    assert (r1["start"], r1["end"]) == (ts(-25), ts(5))
    r2 = batch_job.run(spark, pg_dsn, base, now=ts(12, 0))   # end = 10:10, start = min(10:05, 10:00)
    assert (r2["start"], r2["end"]) == (ts(0), ts(10))
    assert _q(pg_dsn, "SELECT coverage_start, boundary FROM merge_boundary") == [(ts(-25), ts(10))]
    r3 = batch_job.run(spark, pg_dsn, base, now=ts(12, 0))   # nothing new: same range, same result
    assert r3["boundary_advanced"] is False


def test_compute_range_rules():
    now = datetime(2026, 11, 27, 10, 7, 30, tzinfo=timezone.utc)
    kw = dict(align_minutes=60, safety_lag_seconds=300, lookback_minutes=180, initial_lookback_minutes=1440)
    s, e = batch_job.compute_range(now, None, **kw)
    assert e == datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc) and s == e - timedelta(days=1)
    prev = datetime(2026, 11, 27, 4, 0, tzinfo=timezone.utc)   # system was off for a while
    s, e = batch_job.compute_range(now, prev, **kw)
    assert s == prev                                            # starts at old boundary: no gap
    assert batch_job.hour_partitions("s3a://b/raw/events", s, e)[0] == "s3a://b/raw/events/dt=2026-11-27/hr=04"


def test_empty_s3_does_not_wipe_speed_numbers(spark, pg_dsn, tmp_path):
    """Wrong bucket / spooled uploads: S3 has nothing for a range the speed layer has data for.
    The batch run must fail and leave the boundary alone instead of serving zeros."""
    import pytest
    conn = pg_writer.connect(pg_dsn)
    pg_writer.upsert_speed(conn, [{"window_start": ts(1), "window_end": ts(2), "venue_id": "VENUE_01",
                                   "zone_id": "GATE_A", "source_type": "gate", "total_entries": 5,
                                   "total_exits": 0, "net_occupancy_change": 5, "avg_queue_length": None,
                                   "avg_wait_seconds": None, "max_occupancy": None, "event_count": 5}])
    conn.close()
    (tmp_path / "raw").mkdir()
    with pytest.raises(RuntimeError, match="refusing"):
        batch_job.run(spark, pg_dsn, "file://" + str(tmp_path / "raw"), ts(0), ts(10))
    assert _q(pg_dsn, "SELECT count(*) FROM merge_boundary") == [(0,)]
    assert _q(pg_dsn, "SELECT status FROM processing_runs") == [("FAILED",)]
    assert _q(pg_dsn, "SELECT layer, event_count FROM v_aggregates_merged") == [("speed", 5)]
