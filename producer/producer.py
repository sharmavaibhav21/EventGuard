"""EventGuard producer: SIMULATED gate / food-court / parking events -> Kafka + S3.

Run:  python -m producer.producer          (all settings from environment, see .env.example)

Per event it: generates (or injects a duplicate / late / out-of-order / invalid event),
validates against the contract, sends valid events through the DualWriter and invalid
ones to the dead-letter topic with a reason code. Rate is held at EVENTS_PER_SECOND.
"""
from __future__ import annotations

import json
import logging
import random
import signal
import sys
import time
import uuid
from collections import Counter, deque
from datetime import datetime, timedelta, timezone

from producer.config import ProducerConfig
from producer.event_schema import format_ts, parse_ts
from producer.simulators.base import ShowClock
from producer.simulators.food_court import FoodCourtSimulator
from producer.simulators.gate import GateSimulator
from producer.simulators.parking import ParkingSimulator
from producer import jsonlog
from producer.validation import to_json, validate, validate_json

log = logging.getLogger("eventguard.producer")

SOURCE_MIX = (("gate", 0.5), ("food_court", 0.25), ("parking", 0.25))


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def corrupt(event: dict, rng: random.Random) -> str:
    """Return a deliberately INVALID raw payload (for data-quality demos)."""
    e = dict(event)
    kind = rng.choice(("missing", "negative", "zone", "timestamp", "future", "enum", "mismatch", "json"))
    if kind == "missing":
        e.pop("event_id")
    elif kind == "negative":
        e.update(zone_id="GATE_A", source_type="gate", event_type="entry", count_delta=-5,
                 queue_length=None, wait_seconds=None, occupancy=None)
    elif kind == "zone":
        e["zone_id"] = "GATE_Z"
    elif kind == "timestamp":
        e["event_time"] = "27/11/2026 10:00"
    elif kind == "future":
        e["event_time"] = format_ts(parse_ts(e["produced_at"]) + timedelta(hours=1))
    elif kind == "enum":
        e["event_type"] = "teleport"
    elif kind == "mismatch":
        e["source_type"] = "parking" if e["source_type"] != "parking" else "gate"
    else:
        return '{"event_id": "broken-json", '  # truncated JSON
    return to_json(e)


def dlq_record(raw: str, reason: str, detail: str, now: datetime) -> dict:
    try:
        event_id = json.loads(raw).get("event_id")
    except (ValueError, AttributeError):
        event_id = None
    return {
        "dlq_id": str(uuid.uuid4()),
        "stage": "producer",
        "reason_code": reason,
        "detail": detail,
        "event_id": event_id if isinstance(event_id, str) else None,
        "raw_payload": raw,
        "rejected_at": format_ts(now),
    }


class EventFactory:
    """Chooses what to emit next: a normal simulated event or an injected test case."""

    def __init__(self, cfg: ProducerConfig, rng: random.Random, start: datetime):
        self.cfg = cfg
        self.rng = rng
        clock = ShowClock(start, cfg.show_start_offset_min, cfg.show_duration_min)
        self.sims = {
            "gate": GateSimulator(clock, cfg.venue_id, rng),
            "food_court": FoodCourtSimulator(clock, cfg.venue_id, rng),
            "parking": ParkingSimulator(clock, cfg.venue_id, rng),
        }
        self.recent = deque(maxlen=500)

    def _simulated(self, now: datetime) -> dict:
        r, acc = self.rng.random(), 0.0
        for name, weight in SOURCE_MIX:
            acc += weight
            if r < acc:
                return self.sims[name].next_event(now)
        return self.sims["gate"].next_event(now)

    def next(self, now: datetime) -> tuple[str, dict | str]:
        """Returns (kind, payload). kind in normal|duplicate|late|out_of_order|invalid.
        payload is a dict for valid kinds and a raw string for 'invalid'."""
        c, r = self.cfg, self.rng.random()
        if r < c.duplicate_rate and self.recent:
            return "duplicate", dict(self.rng.choice(self.recent))
        r -= c.duplicate_rate
        event = self._simulated(now)
        if r < c.late_event_rate:
            # older than the watermark: the speed layer will drop it, batch will count it
            delay = self.rng.uniform(c.watermark_seconds + 30, c.max_lateness_seconds)
            event["event_time"] = format_ts(now - timedelta(seconds=delay))
            return "late", event
        r -= c.late_event_rate
        if r < c.out_of_order_rate:
            # out of order but inside the watermark: the speed layer still counts it
            delay = self.rng.uniform(1, max(1, c.watermark_seconds - 30))
            event["event_time"] = format_ts(now - timedelta(seconds=delay))
            return "out_of_order", event
        r -= c.out_of_order_rate
        if r < c.invalid_rate:
            return "invalid", corrupt(event, self.rng)
        return "normal", event


class Producer:
    def __init__(self, cfg: ProducerConfig, writer, rng: random.Random | None = None,
                 now_fn=utcnow, monotonic=time.monotonic, sleep=time.sleep, metrics_sink=None):
        self.cfg = cfg
        self.writer = writer
        self.rng = rng or (random.Random(cfg.seed) if cfg.seed else random.Random())
        self.now_fn = now_fn
        self.monotonic = monotonic
        self.sleep = sleep
        self.metrics: Counter = writer.metrics
        self.metrics_sink = metrics_sink
        self.started_at = now_fn()
        self.run_id = f"{cfg.producer_id}@{format_ts(self.started_at)}"
        self.factory = EventFactory(cfg, self.rng, self.started_at)
        self.stopping = False

    def emit_one(self) -> None:
        now = self.now_fn()
        kind, payload = self.factory.next(now)
        self.metrics["generated"] += 1
        if kind != "normal":
            self.metrics[f"injected_{kind}"] += 1
        if kind == "invalid":
            raw = payload
            rejection = validate_json(raw, received_at=now)
            if rejection is None:  # corruption accidentally produced a valid record
                self.writer.write(json.loads(raw))
                self.metrics["valid"] += 1
                return
        else:
            rejection = validate(payload, received_at=now)
            raw = None
        if rejection is not None:
            self.metrics["invalid"] += 1
            self.metrics[f"invalid_{rejection[0]}"] += 1
            self.writer.write_dlq(dlq_record(raw or to_json(payload), rejection[0], rejection[1], now))
            return
        self.metrics["valid"] += 1
        self.writer.write(payload)
        if kind != "duplicate":
            self.factory.recent.append(payload)

    def run(self) -> None:
        cfg = self.cfg
        started = self.monotonic()  # wall time, for DURATION_SECONDS and the final rate
        t0 = started                # rate schedule origin; moves forward after a stall
        sent = 0
        last_report, last_sent = started, 0
        while not self.stopping:
            now_m = self.monotonic()
            if cfg.duration_seconds and now_m - started >= cfg.duration_seconds:
                break
            due = int((now_m - t0) * cfg.events_per_second) - sent
            # after a long stall (e.g. host paused) don't burst: skip the backlog beyond
            # 2 seconds of events by moving the schedule forward
            cap = int(cfg.events_per_second * 2) + 1
            if due > cap:
                self.metrics["rate_backlog_skipped"] += due - cap
                t0 += (due - cap) / cfg.events_per_second
                due = cap
            for _ in range(max(due, 0)):
                self.emit_one()
                sent += 1
            self.writer.tick()
            now_m = self.monotonic()
            if now_m - last_report >= cfg.metrics_interval_seconds:
                self.report(rate=(sent - last_sent) / (now_m - last_report))
                last_report, last_sent = now_m, sent
            self.sleep(0.01)
        elapsed = max(self.monotonic() - started, 1e-9)
        self.report(rate=sent / elapsed, final=True)

    def report(self, rate: float, final: bool = False) -> None:
        snapshot = dict(self.metrics)
        snapshot["spool_kafka_pending"] = self.writer.kafka_spool.pending()
        log.info({"msg": "producer_metrics", "final": final, "run_id": self.run_id,
                             "measured_eps": round(rate, 2), **snapshot})
        if self.metrics_sink is not None:
            try:
                self.metrics_sink(self.run_id, self.started_at, self.now_fn(), snapshot, rate)
            except Exception as exc:  # metrics must never stop event production
                log.warning("could not write producer metrics to Postgres: %s", exc)


def pg_metrics_sink(dsn: str, job: str = "producer"):
    """Upsert cumulative counters into quality_metrics (job='producer' or 'cv_adapter')."""
    import psycopg2

    def sink(run_id, started_at, now, snapshot, rate):
        rows = [(name, int(v)) for name, v in snapshot.items()]
        rows.append(("measured_eps_x100", int(rate * 100)))
        conn = psycopg2.connect(dsn, connect_timeout=3)
        try:
            with conn, conn.cursor() as cur:
                cur.executemany(
                    """INSERT INTO quality_metrics (job, run_id, metric_name, metric_value,
                                                    period_start, period_end)
                       VALUES (%s, %s, %s, %s, %s, %s)
                       ON CONFLICT (job, run_id, metric_name) DO UPDATE
                       SET metric_value = EXCLUDED.metric_value,
                           period_end = EXCLUDED.period_end, recorded_at = now()""",
                    [(job, run_id, n, v, started_at, now) for n, v in rows])
        finally:
            conn.close()

    return sink


def main() -> int:
    jsonlog.setup()

    cfg = ProducerConfig()
    cfg.validate()

    from producer.dual_writer import DualWriter, KafkaSink, S3Uploader
    from producer.spool import KafkaSpool, S3Spool

    s3_spool = S3Spool(cfg.spool_dir, cfg.s3_prefix, cfg.producer_id,
                       cfg.s3_flush_seconds, cfg.s3_flush_max_events)
    recovered = s3_spool.recover()
    writer = DualWriter(
        kafka=KafkaSink(cfg.kafka_bootstrap, cfg.producer_id),
        uploader=S3Uploader(cfg.s3_bucket, cfg.s3_endpoint_url, cfg.aws_region),
        s3_spool=s3_spool,
        kafka_spool=KafkaSpool(cfg.spool_dir),
        topic=cfg.topic,
        dlq_topic=cfg.dlq_topic,
    )
    writer.metrics["s3_files_recovered"] += recovered
    writer.metrics["s3_partial_lines_dropped"] += s3_spool.partial_lines_dropped
    producer = Producer(cfg, writer, metrics_sink=pg_metrics_sink(cfg.pg_dsn) if cfg.pg_dsn else None)

    def stop(signum, _frame):
        log.info({"msg": "stopping", "signal": signum})
        producer.stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log.info({"msg": "producer_start", "run_id": producer.run_id,
                         "events_per_second": cfg.events_per_second, "topic": cfg.topic,
                         "bucket": cfg.s3_bucket, "recovered_s3_files": recovered,
                         "note": "ALL EVENTS ARE SIMULATED"})
    try:
        producer.run()
    finally:
        writer.close()
        # counters AFTER the final Kafka flush and S3 upload
        log.info({"msg": "producer_closed", "run_id": producer.run_id, **dict(writer.metrics),
                  "spool_kafka_pending": writer.kafka_spool.pending(),
                  "spool_s3_pending_events": s3_spool.pending_events()})
    return 0


if __name__ == "__main__":
    sys.exit(main())
