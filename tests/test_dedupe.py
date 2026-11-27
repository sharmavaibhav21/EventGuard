"""Deduplication by event_id in both layers."""
from tests.conftest import ev, run_stream_on_files, ts, write_jsonl


def test_stream_dedupe_across_micro_batches(spark, tmp_path):
    src = tmp_path / "src"
    a, b = ev("dup-1", ts(3, 1), count_delta=4), ev("u-2", ts(3, 2), count_delta=1)
    write_jsonl(src / "f1.jsonl", [a, b, a], mtime=1_700_000_001)  # duplicate inside a batch
    write_jsonl(src / "f2.jsonl", [a, ev("u-3", ts(3, 5))], mtime=1_700_000_002)  # and across batches
    got = run_stream_on_files(spark, [], tmp_path / "ck", src)
    [row] = got.values()
    assert row["event_count"] == 3
    assert row["total_entries"] == 4 + 1 + 1  # dup-1 counted once


def test_batch_dedupe_keeps_one_row_per_event_id(spark):
    from jobs.shared_transformations import dedupe_batch, parse_valid, validated
    from producer.validation import to_json

    a = ev("same", ts(0, 1))
    a_resent = dict(a, produced_at="2026-11-27T10:00:09.000Z")  # resent later, same id
    rows = [(to_json(a),), (to_json(a_resent),), (to_json(a),), (to_json(ev("other", ts(0, 2))),)]
    df = dedupe_batch(parse_valid(validated(spark.createDataFrame(rows, "value string"))))
    got = {r["event_id"]: r for r in df.collect()}
    assert sorted(got) == ["other", "same"]
    assert got["same"]["produced_at"].isoformat().startswith("2026-11-27T10:00:01")  # earliest copy wins


def test_producer_duplicate_injection_does_not_inflate_counts(spark, tmp_path):
    """End-to-end on the producer side: injected duplicates reach the pipeline with the
    same event_id and the aggregates are unchanged by them."""
    import random

    from producer.config import ProducerConfig
    from producer.dual_writer import DualWriter
    from producer.producer import Producer
    from producer.spool import KafkaSpool, S3Spool
    from producer.tests.fakes import FakeKafka, FakeUploader
    from jobs.shared_transformations import aggregate, dedupe_batch, parse_valid, validated

    cfg = ProducerConfig()
    cfg.s3_bucket, cfg.duplicate_rate, cfg.late_event_rate = "b", 0.3, 0.0
    cfg.out_of_order_rate, cfg.invalid_rate = 0.0, 0.0
    kafka = FakeKafka()
    w = DualWriter(kafka, FakeUploader(), S3Spool(str(tmp_path / "sp"), "raw/events", "p", 60, 10**6),
                   KafkaSpool(str(tmp_path / "sp")), cfg.topic, cfg.dlq_topic)
    p = Producer(cfg, w, rng=random.Random(5))
    for _ in range(400):
        p.emit_one()
    kafka.flush(0)
    values = [v for t, _, v in kafka.delivered if t == cfg.topic]
    assert p.metrics["injected_duplicate"] > 50
    with_dups = spark.createDataFrame([(v,) for v in values], "value string")
    unique = spark.createDataFrame([(v,) for v in dict.fromkeys(values)], "value string")
    agg = lambda df: sorted(map(tuple, aggregate(dedupe_batch(parse_valid(validated(df)))).collect()))
    assert agg(with_dups) == agg(unique)
