import json
import os
from datetime import datetime, timezone

from producer.event_schema import make_event
from producer.spool import KafkaSpool, S3Spool
from producer.tests.fakes import ManualClock
from producer.validation import to_json


def _event(hour=10, minute=0):
    t = datetime(2026, 11, 27, hour, minute, tzinfo=timezone.utc)
    return make_event(zone_id="GATE_A", event_type="entry", device_id="D1", event_time=t,
                      produced_at=t, venue_id="VENUE_01", count_delta=1)


def test_partitions_by_event_time_hour(tmp_path):
    clock = ManualClock()
    sp = S3Spool(str(tmp_path), "raw/events", "p1", flush_seconds=60, flush_max_events=1000, clock=clock)
    for h in (9, 10, 10):
        e = _event(hour=h)
        sp.append(e, to_json(e))
    sp.seal_all()
    keys = sorted(k for k, _ in sp.ready_files())
    assert len(keys) == 2
    assert keys[0].startswith("raw/events/dt=2026-11-27/hr=09/part-p1-")
    assert keys[1].startswith("raw/events/dt=2026-11-27/hr=10/part-p1-")
    assert sp.pending_events() == 3


def test_rotates_by_age_and_by_size(tmp_path):
    clock = ManualClock()
    sp = S3Spool(str(tmp_path), "raw/events", "p1", flush_seconds=60, flush_max_events=3, clock=clock)
    for _ in range(3):  # hits size limit -> sealed immediately
        e = _event(); sp.append(e, to_json(e))
    assert len(sp.ready_files()) == 1
    e = _event(); sp.append(e, to_json(e))
    sp.rotate_due()
    assert len(sp.ready_files()) == 1  # not old enough yet
    clock.advance(61)
    sp.rotate_due()
    assert len(sp.ready_files()) == 2


def test_recover_seals_open_files_and_drops_only_torn_line(tmp_path):
    sp = S3Spool(str(tmp_path), "raw/events", "p1", 60, 1000, clock=ManualClock())
    e1, e2 = _event(), _event()
    sp.append(e1, to_json(e1)); sp.append(e2, to_json(e2))
    sp.flush_os_buffers()
    # simulate a crash in the middle of writing a third line
    fh = next(iter(sp._open.values()))["fh"]
    fh.write('{"event_id":"torn'); fh.flush()
    sp2 = S3Spool(str(tmp_path), "raw/events", "p1", 60, 1000, clock=ManualClock())
    assert sp2.recover() == 1
    assert sp2.partial_lines_dropped == 1
    [(key, path)] = sp2.ready_files()
    lines = open(path).read().splitlines()
    assert [json.loads(l)["event_id"] for l in lines] == [e1["event_id"], e2["event_id"]]


def test_kafka_spool_round_trip_in_order(tmp_path):
    ks = KafkaSpool(str(tmp_path), segment_max_lines=2)
    for i in range(5):
        ks.append("t", "k", f"v{i}")
    ks.rotate()
    got = [v for seg in ks.segments() for _, _, v in ks.read(seg)]
    assert got == [f"v{i}" for i in range(5)]
    assert ks.pending() == 5
    assert len(ks.segments()) == 3


def test_kafka_spool_skips_torn_line_instead_of_crashing(tmp_path):
    ks = KafkaSpool(str(tmp_path))
    ks.append("t", "k", "v1")
    ks.rotate()
    [seg] = ks.segments()
    with open(seg, "a") as fh:
        fh.write('{"topic": "t", "key": "k", "val')  # crash mid-write
    assert [v for _, _, v in ks.read(seg)] == ["v1"]
    assert ks.torn_lines_skipped == 1
