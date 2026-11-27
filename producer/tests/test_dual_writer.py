"""Dual-write behaviour: both sinks get every event, partial failures are repaired."""
import json
from datetime import datetime, timedelta, timezone

from producer.dual_writer import DualWriter
from producer.event_schema import make_event
from producer.spool import KafkaSpool, S3Spool
from producer.tests.fakes import FakeKafka, FakeUploader, ManualClock


def _events(n):
    t0 = datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc)
    return [make_event(zone_id="GATE_A", event_type="entry", device_id="D1",
                       event_time=t0 + timedelta(seconds=i), produced_at=t0 + timedelta(seconds=i),
                       venue_id="VENUE_01", count_delta=1) for i in range(n)]


def _writer(tmp_path, clock):
    kafka, s3 = FakeKafka(), FakeUploader()
    w = DualWriter(kafka, s3,
                   S3Spool(str(tmp_path), "raw/events", "p1", 60, 10_000, clock=clock),
                   KafkaSpool(str(tmp_path)), "eventguard-events", "eventguard-dlq",
                   clock=clock, replay_interval_seconds=0)
    return w, kafka, s3


def _s3_ids(s3):
    return [json.loads(l)["event_id"] for body in s3.objects.values() for l in body.decode().splitlines()]


def test_happy_path_every_event_in_both_sinks(tmp_path):
    clock = ManualClock()
    w, kafka, s3 = _writer(tmp_path, clock)
    events = _events(100)
    for e in events:
        w.write(e)
    clock.advance(61)
    w.tick()
    ids = [e["event_id"] for e in events]
    assert [json.loads(v)["event_id"] for _, _, v in kafka.delivered] == ids
    assert sorted(_s3_ids(s3)) == sorted(ids)
    assert all(k.startswith("raw/events/dt=2026-11-27/hr=10/") for k in s3.objects)


def test_kafka_down_then_recovers_no_loss(tmp_path):
    clock = ManualClock()
    w, kafka, s3 = _writer(tmp_path, clock)
    events = _events(50)
    kafka.down = True
    for e in events[:30]:
        w.write(e)
    w.tick()  # callbacks fail -> spooled; replay attempt also fails
    assert w.metrics["kafka_spooled"] == 30
    assert w.kafka_spool.pending() == 30
    kafka.down = False
    for e in events[30:]:
        w.write(e)
    w.tick()  # replay succeeds
    delivered = [json.loads(v)["event_id"] for _, _, v in kafka.delivered]
    assert sorted(set(delivered)) == sorted(e["event_id"] for e in events)
    assert w.kafka_spool.pending() == 0
    assert w.metrics["kafka_replayed"] == 30
    # spooled messages are replayed in their original order
    replayed = [d for d in delivered if d in {e["event_id"] for e in events[:30]}]
    assert replayed == [e["event_id"] for e in events[:30]]


def test_s3_down_then_recovers_no_loss_same_key(tmp_path):
    clock = ManualClock()
    w, kafka, s3 = _writer(tmp_path, clock)
    events = _events(20)
    for e in events:
        w.write(e)
    s3.down = True
    clock.advance(61)
    w.tick()
    assert s3.objects == {}
    assert w.metrics["s3_upload_failures"] == 1
    [(key, _)] = w.s3_spool.ready_files()
    s3.down = False
    w.tick()  # still inside backoff window
    assert s3.objects == {}
    clock.advance(2)
    w.tick()
    assert list(s3.objects) == [key]  # retried with the same object key
    assert sorted(_s3_ids(s3)) == sorted(e["event_id"] for e in events)
    assert w.s3_spool.ready_files() == []
    # Kafka side was unaffected by the S3 outage: a partial write, repaired
    assert len(kafka.delivered) == 20


def test_close_flushes_everything(tmp_path):
    clock = ManualClock()
    w, kafka, s3 = _writer(tmp_path, clock)
    events = _events(7)
    for e in events:
        w.write(e)
    w.close()  # no time passed, open file must still be sealed and uploaded
    assert sorted(_s3_ids(s3)) == sorted(e["event_id"] for e in events)
    assert len(kafka.delivered) == 7


def test_outage_never_blocks_producer_in_flush(tmp_path):
    """While Kafka is down no replay is attempted, so the loop never waits in flush()."""
    clock = ManualClock()
    w, kafka, s3 = _writer(tmp_path, clock)
    kafka.down = True
    for e in _events(10):
        w.write(e)
    for _ in range(5):
        w.tick()
        clock.advance(20)
    assert kafka.flush_calls == 0
    assert w.kafka_spool.pending() == 10
    kafka.down = False
    w.write(_events(1)[0] | {"event_id": "after-recovery"})
    w.tick()  # live delivery succeeds -> replay runs
    assert w.kafka_spool.pending() == 0 and kafka.flush_calls == 1
