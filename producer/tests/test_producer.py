"""Producer: rate control and duplicate / late / out-of-order / invalid injection."""
import json
import random
import time
from datetime import datetime, timezone

from producer.config import ProducerConfig
from producer.dual_writer import DualWriter
from producer.event_schema import parse_ts
from producer.producer import Producer
from producer.spool import KafkaSpool, S3Spool
from producer.tests.fakes import FakeKafka, FakeUploader


def _cfg(**kw):
    cfg = ProducerConfig()
    cfg.s3_bucket = "test-bucket"
    cfg.metrics_interval_seconds = 3600
    for k, v in kw.items():
        setattr(cfg, k, v)
    cfg.validate()
    return cfg


def _producer(tmp_path, cfg):
    kafka = FakeKafka()
    w = DualWriter(kafka, FakeUploader(), S3Spool(str(tmp_path), "raw/events", "p1", 60, 100000),
                   KafkaSpool(str(tmp_path)), cfg.topic, cfg.dlq_topic)
    return Producer(cfg, w, rng=random.Random(7)), kafka


def test_rate_reaches_50_events_per_second(tmp_path):
    cfg = _cfg(events_per_second=50, duration_seconds=3)
    p, kafka = _producer(tmp_path, cfg)
    t0 = time.monotonic()
    p.run()
    elapsed = time.monotonic() - t0
    n = p.metrics["generated"]
    assert n >= 50 * 3 - 2, n
    assert n / elapsed >= 48


def test_injections_are_flagged_and_routed(tmp_path):
    cfg = _cfg(duplicate_rate=0.1, late_event_rate=0.1, out_of_order_rate=0.1, invalid_rate=0.1)
    p, kafka = _producer(tmp_path, cfg)
    for _ in range(3000):
        p.emit_one()
    p.writer.kafka.flush(0)
    m = p.metrics
    for kind in ("duplicate", "late", "out_of_order", "invalid"):
        assert 200 < m[f"injected_{kind}"] < 400, (kind, m[f"injected_{kind}"])
    assert m["valid"] + m["invalid"] == 3000

    main = [json.loads(v) for t, _, v in kafka.delivered if t == cfg.topic]
    dlq = [json.loads(v) for t, _, v in kafka.delivered if t == cfg.dlq_topic]
    assert len(dlq) == m["invalid"]
    assert all(r["reason_code"] and r["raw_payload"] for r in dlq)
    ids = [e["event_id"] for e in main]
    assert len(ids) - len(set(ids)) == m["injected_duplicate"]  # duplicates keep their event_id

    lags = [(parse_ts(e["produced_at"]) - parse_ts(e["event_time"])).total_seconds() for e in main]
    beyond = sum(1 for s in lags if s > cfg.watermark_seconds)
    assert beyond >= m["injected_late"]  # late ones are behind the watermark


def test_config_rejects_bad_rates():
    cfg = ProducerConfig()
    cfg.s3_bucket = "b"
    cfg.duplicate_rate = 1.5
    try:
        cfg.validate()
    except ValueError:
        return
    raise AssertionError("expected ValueError")


def test_stall_does_not_cause_a_burst(tmp_path):
    """After the host pauses for 60 s the producer skips the backlog instead of emitting
    it at hundreds of times the configured rate."""
    cfg = _cfg(events_per_second=50, duration_seconds=70)
    p, kafka = _producer(tmp_path, cfg)
    clock = {"t": 0.0}
    p.monotonic = lambda: clock["t"]
    def fake_sleep(_):
        clock["t"] += 50.0 if 5.0 <= clock["t"] < 5.02 else 0.01  # one 50 s pause at t=5 s
    p.sleep = fake_sleep
    p.run()
    n = p.metrics["generated"]
    assert n < 50 * 25, n  # ~20 s of real running time at 50/s (+ 2 s catch-up), not 70 s worth
    assert p.metrics["rate_backlog_skipped"] > 2000
