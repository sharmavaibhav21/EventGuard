"""Serving layer: merged view boundary (no gap / overlap / double count), failed batch,
batch correction, contiguity rule, alerts. Runs against real Postgres (TEST_PG_DSN)."""
from datetime import datetime, timedelta, timezone

import psycopg2
import pytest

from jobs import pg_writer

T0 = datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc)


def m(i):  # minute i after T0
    return T0 + timedelta(minutes=i)


def row(i, zone="GATE_A", src="gate", entries=1, events=1, occ=None, wait=None):
    return {"window_start": m(i), "window_end": m(i + 1), "venue_id": "VENUE_01", "zone_id": zone,
            "source_type": src, "total_entries": entries, "total_exits": 0, "net_occupancy_change": entries,
            "avg_queue_length": None, "avg_wait_seconds": wait, "max_occupancy": occ, "event_count": events}


def merged(conn):
    with conn.cursor() as cur:
        cur.execute("""SELECT window_start, zone_id, layer, event_count FROM v_aggregates_merged
                       ORDER BY window_start, zone_id""")
        out = cur.fetchall()
    conn.commit()
    return out


@pytest.fixture
def conn(pg_dsn):
    c = pg_writer.connect(pg_dsn)
    yield c
    c.close()


def test_no_batch_yet_everything_from_speed(conn):
    pg_writer.upsert_speed(conn, [row(i) for i in range(5)])
    got = merged(conn)
    assert [r[2] for r in got] == ["speed"] * 5


def test_boundary_no_overlap_no_gap_no_double_count(conn):
    # speed has minutes 0..9, batch recomputed minutes 0..5 -> boundary 10:06
    pg_writer.upsert_speed(conn, [row(i, events=1) for i in range(10)])
    res = pg_writer.replace_batch_range(conn, m(0), m(6), [row(i, events=7) for i in range(6)], "b1")
    assert res == {"coverage_start": m(0), "boundary": m(6), "advanced": True}
    got = merged(conn)
    starts = [r[0] for r in got]
    assert len(starts) == len(set(starts)) == 10            # every window exactly once
    assert starts == [m(i) for i in range(10)]              # no gap
    assert [r[2] for r in got] == ["batch"] * 6 + ["speed"] * 4
    assert [r[3] for r in got] == [7] * 6 + [1] * 4         # batch values where covered


def test_batch_window_with_no_events_is_authoritative_zero(conn):
    """Speed counted something in a covered window that batch did not find in S3:
    batch wins (shows nothing) and the correction view reports the difference."""
    pg_writer.upsert_speed(conn, [row(0), row(1)])
    pg_writer.replace_batch_range(conn, m(0), m(2), [row(0)], "b1")
    assert [(r[0], r[2]) for r in merged(conn)] == [(m(0), "batch")]
    with conn.cursor() as cur:
        cur.execute("SELECT window_start, event_count_correction FROM v_batch_speed_correction ORDER BY 1")
        assert cur.fetchall() == [(m(0), 0), (m(1), -1)]


def test_speed_before_coverage_start_is_kept(conn):
    pg_writer.upsert_speed(conn, [row(i) for i in range(6)])
    pg_writer.replace_batch_range(conn, m(3), m(5), [row(3), row(4)], "b1")
    assert [r[2] for r in merged(conn)] == ["speed", "speed", "speed", "batch", "batch", "speed"]


def test_batch_correction_of_late_events(conn):
    """Speed under-counted minute 2 (late events dropped by the watermark); batch fixes it."""
    pg_writer.upsert_speed(conn, [row(0, events=5), row(1, events=5), row(2, events=3)])
    before = {r[0]: r[3] for r in merged(conn)}
    assert before[m(2)] == 3
    pg_writer.replace_batch_range(conn, m(0), m(3), [row(0, events=5), row(1, events=5), row(2, events=8)], "b1")
    after = {r[0]: r[3] for r in merged(conn)}
    assert after == {m(0): 5, m(1): 5, m(2): 8}
    with conn.cursor() as cur:
        cur.execute("SELECT window_start, event_count_correction FROM v_batch_speed_correction "
                    "WHERE event_count_correction <> 0")
        assert cur.fetchall() == [(m(2), 5)]


def test_failed_batch_leaves_boundary_and_data_untouched(conn):
    pg_writer.replace_batch_range(conn, m(0), m(3), [row(i, events=2) for i in range(3)], "good")
    bad = row(1, events=99)
    bad["event_count"] = None  # violates NOT NULL inside the transaction
    with pytest.raises(psycopg2.errors.NotNullViolation):
        pg_writer.replace_batch_range(conn, m(0), m(6), [bad], "bad")
    conn.rollback()
    assert pg_writer.get_boundary(conn) == (m(0), m(3))
    assert [(r[0], r[3]) for r in merged(conn)] == [(m(i), 2) for i in range(3)]


def test_rejects_rows_outside_its_range(conn):
    with pytest.raises(ValueError):
        pg_writer.replace_batch_range(conn, m(0), m(2), [row(5)], "b1")
    assert pg_writer.get_boundary(conn) is None


def test_contiguity_rule(conn):
    pg_writer.replace_batch_range(conn, m(0), m(10), [], "b1")
    # overlapping, extends forward
    assert pg_writer.replace_batch_range(conn, m(5), m(20), [], "b2")["boundary"] == m(20)
    # disjoint range far in the future: data written but boundary not moved (would create a gap)
    res = pg_writer.replace_batch_range(conn, m(60), m(70), [row(60)], "b3")
    assert res == {"coverage_start": m(0), "boundary": m(20), "advanced": False}
    assert all(r[0] != m(60) or r[2] == "speed" for r in merged(conn))
    # extending backwards is allowed when it touches coverage
    assert pg_writer.replace_batch_range(conn, m(-10), m(0), [], "b4")["coverage_start"] == m(-10)


def test_boundary_must_be_minute_aligned(conn):
    with pytest.raises(psycopg2.errors.CheckViolation):
        pg_writer.replace_batch_range(conn, m(0), m(1) + timedelta(seconds=30), [], "b1")
    conn.rollback()


def test_speed_upsert_is_idempotent(conn):
    pg_writer.upsert_speed(conn, [row(0, events=3)])
    pg_writer.upsert_speed(conn, [row(0, events=4)])  # update mode re-emits the full window value
    pg_writer.upsert_speed(conn, [row(0, events=4)])  # replay after restart
    assert merged(conn) == [(m(0), "GATE_A", "speed", 4)]


def test_alerts_from_merged_view(conn):
    pg_writer.upsert_speed(conn, [
        row(0, zone="PARK_N", src="parking", entries=0, occ=1950),       # 97.5% of 2000 -> warning
        row(1, zone="PARK_N", src="parking", entries=0, occ=200),        # fine
        row(0, zone="STAGE_MAIN", src="cv_camera", entries=0, occ=1000), # 100% -> critical
        row(0, zone="FOOD_1", src="food_court", entries=0, wait=700.0),  # > 600 s -> warning
    ])
    pg_writer.refresh_alerts(conn, lookback="100 years")
    with conn.cursor() as cur:
        cur.execute("SELECT zone_id, rule_id, severity FROM alerts ORDER BY zone_id")
        got = cur.fetchall()
    assert got == [("FOOD_1", "QUEUE_WAIT_HIGH", "warning"),
                   ("PARK_N", "PARKING_NEAR_FULL", "warning"),
                   ("STAGE_MAIN", "OCCUPANCY_HIGH", "critical")]
    # running it again changes nothing
    pg_writer.refresh_alerts(conn, lookback="100 years")
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM alerts")
        assert cur.fetchone()[0] == 3


def test_venue_occupancy_running_sum(conn):
    pg_writer.upsert_speed(conn, [row(0, entries=10), row(1, entries=5)])
    with conn.cursor() as cur:
        cur.execute("SELECT window_start, occupancy FROM v_zone_occupancy WHERE zone_id = 'VENUE_GATES' ORDER BY 1")
        assert cur.fetchall() == [(m(0), 10), (m(1), 15)]
