"""Event-time windows, metric formulas, stream/batch parity and the late-event correction."""
from datetime import datetime

from tests.conftest import ev, rows_by_key, run_stream_on_files, ts, write_jsonl


def _batch_aggregate(spark, events):
    from jobs.shared_transformations import aggregate, dedupe_batch, parse_valid, validated
    from producer.validation import to_json

    df = spark.createDataFrame([(to_json(e),) for e in events], "value string")
    return rows_by_key(aggregate(dedupe_batch(parse_valid(validated(df)))).collect())


def _naive(dt):
    return dt.replace(tzinfo=None)  # Spark hands back naive UTC (TZ forced to UTC)


def test_tumbling_window_boundaries(spark):
    events = [
        ev("a", ts(0, 0)),                    # 10:00:00.000 -> [10:00, 10:01)
        ev("b", ts(0, 59.999)),               # 10:00:59.999 -> [10:00, 10:01)
        ev("c", ts(1, 0)),                    # 10:01:00.000 -> [10:01, 10:02)
    ]
    got = _batch_aggregate(spark, events)
    w0 = got[(_naive(ts(0)), "VENUE_01", "GATE_A", "gate")]
    w1 = got[(_naive(ts(1)), "VENUE_01", "GATE_A", "gate")]
    assert w0["event_count"] == 2 and w0["window_end"] == _naive(ts(1))
    assert w1["event_count"] == 1


def test_metric_formulas(spark):
    events = [
        ev("g1", ts(0, 1), event_type="entry", count_delta=5),
        ev("g2", ts(0, 2), event_type="entry", count_delta=3),
        ev("g3", ts(0, 3), event_type="exit", count_delta=2),
        ev("f1", ts(0, 4), zone="FOOD_1", event_type="queue_sample", queue_length=10, wait_seconds=250.1),
        ev("f2", ts(0, 5), zone="FOOD_1", event_type="queue_sample", queue_length=21, wait_seconds=500.2),
        ev("f3", ts(0, 6), zone="FOOD_1", event_type="order", count_delta=2),
        ev("p1", ts(0, 7), zone="PARK_N", event_type="vehicle_in", count_delta=4),
        ev("p2", ts(0, 8), zone="PARK_N", event_type="vehicle_out", count_delta=1),
        ev("p3", ts(0, 9), zone="PARK_N", event_type="occupancy_sample", occupancy=120),
        ev("p4", ts(0, 10), zone="PARK_N", event_type="occupancy_sample", occupancy=150),
        ev("s1", ts(0, 11), zone="STAGE_MAIN", event_type="occupancy_sample", occupancy=83),
    ]
    got = _batch_aggregate(spark, events)
    k = lambda zone, src: (_naive(ts(0)), "VENUE_01", zone, src)
    gate = got[k("GATE_A", "gate")]
    assert (gate["total_entries"], gate["total_exits"], gate["net_occupancy_change"], gate["event_count"]) == (8, 2, 6, 3)
    assert gate["avg_queue_length"] is None and gate["max_occupancy"] is None
    food = got[k("FOOD_1", "food_court")]
    assert food["avg_queue_length"] == 15.5
    assert food["avg_wait_seconds"] == 375.15
    assert food["total_entries"] == 0 and food["event_count"] == 3  # orders are not entries
    park = got[k("PARK_N", "parking")]
    assert (park["total_entries"], park["total_exits"], park["net_occupancy_change"], park["max_occupancy"]) == (4, 1, 3, 150)
    assert got[k("STAGE_MAIN", "cv_camera")]["max_occupancy"] == 83


def test_invalid_rows_never_reach_aggregates(spark):
    good = ev("ok", ts(0, 1))
    bad = dict(ev("neg", ts(0, 2)), count_delta=-4)
    got = _batch_aggregate(spark, [good, bad])
    assert got[(_naive(ts(0)), "VENUE_01", "GATE_A", "gate")]["total_entries"] == 1


def test_stream_and_batch_give_identical_results(spark, tmp_path):
    """The key Lambda quality requirement: same input -> same numbers in both layers."""
    import random

    rng = random.Random(11)
    zones = [("GATE_A", "entry"), ("GATE_B", "exit"), ("FOOD_2", "queue_sample"),
             ("FOOD_1", "order"), ("PARK_S", "vehicle_in"), ("PARK_S", "occupancy_sample"),
             ("STAGE_MAIN", "occupancy_sample")]
    events = []
    for i in range(600):
        zone, et = rng.choice(zones)
        metrics = {"queue_sample": {"queue_length": rng.randint(0, 50), "wait_seconds": round(rng.uniform(0, 900), 1)},
                   "occupancy_sample": {"occupancy": rng.randint(0, 300)}}.get(et, {"count_delta": rng.randint(1, 9)})
        events.append(ev(f"e{i}", ts(seconds=i * 0.5), zone=zone, event_type=et, **metrics))
    events += [events[10], events[200], events[599]]  # duplicates

    src = tmp_path / "src"
    for n, chunk in enumerate(range(0, len(events), 100)):  # 7 files = 7 micro-batches, in time order
        write_jsonl(src / f"f{n:02d}.jsonl", events[chunk:chunk + 100], mtime=1_700_000_000 + n)
    stream = run_stream_on_files(spark, sorted(src.iterdir()), tmp_path / "ck", src)
    batch = _batch_aggregate(spark, events)
    assert stream.keys() == batch.keys()
    for key in batch:
        assert stream[key] == batch[key], key


def test_late_event_dropped_by_speed_counted_by_batch(spark, tmp_path):
    """Watermark 2 min: an event 9 minutes late is dropped by the speed layer
    (its window was already finalised) but the batch layer counts it.

    Spark >= 3.4 with two stateful operators (dedupe + window) filters late rows with the
    watermark of the PREVIOUS micro-batch, so lateness takes effect one trigger later.
    A running stream always has that previous batch; here f2 plays that role."""
    src = tmp_path / "src"
    on_time = [ev(f"a{i}", ts(10, i)) for i in range(5)]                 # 10:10:00..04
    more = [ev("b1", ts(10, 20))]                                       # next trigger
    late = [ev("late1", ts(1, 0), produced=ts(10, 30))]                 # event 10:01, arrives 10:10:30
    write_jsonl(src / "f1.jsonl", on_time, mtime=1_700_000_001)
    write_jsonl(src / "f2.jsonl", more, mtime=1_700_000_002)
    write_jsonl(src / "f3.jsonl", late, mtime=1_700_000_003)
    on_time = on_time + more
    stream = run_stream_on_files(spark, [], tmp_path / "ck", src)
    batch = _batch_aggregate(spark, on_time + late)
    late_key = (_naive(ts(1)), "VENUE_01", "GATE_A", "gate")
    assert late_key not in stream               # speed undercount
    assert batch[late_key]["event_count"] == 1  # batch correction
    on_key = (_naive(ts(10)), "VENUE_01", "GATE_A", "gate")
    assert stream[on_key]["event_count"] == batch[on_key]["event_count"] == 6


def test_out_of_order_within_watermark_is_counted_by_speed(spark, tmp_path):
    src = tmp_path / "src"
    write_jsonl(src / "f1.jsonl", [ev("x1", ts(10, 0))], mtime=1_700_000_001)
    write_jsonl(src / "f2.jsonl", [ev("x2", ts(9, 0), produced=ts(10, 5))], mtime=1_700_000_002)  # 70 s late
    stream = run_stream_on_files(spark, [], tmp_path / "ck", src)
    assert stream[(_naive(ts(9)), "VENUE_01", "GATE_A", "gate")]["event_count"] == 1


def test_stream_restart_resumes_from_checkpoint(spark, tmp_path):
    """Kill/restart: a second run with the same checkpoint only processes new files
    and keeps the window state (counts continue, nothing double counted)."""
    src, ck = tmp_path / "src", tmp_path / "ck"
    write_jsonl(src / "f1.jsonl", [ev("r1", ts(5, 1)), ev("r2", ts(5, 2))], mtime=1_700_000_001)
    first = run_stream_on_files(spark, [], ck, src)
    key = (_naive(ts(5)), "VENUE_01", "GATE_A", "gate")
    assert first[key]["event_count"] == 2
    # "restart": new query, same checkpoint, one new file with a new event and a replayed duplicate
    write_jsonl(src / "f2.jsonl", [ev("r3", ts(5, 3)), ev("r1", ts(5, 1))], mtime=1_700_000_002)
    second = run_stream_on_files(spark, [], ck, src)
    assert second[key]["event_count"] == 3
