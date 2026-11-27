"""Dual writer: every accepted event goes to Kafka (speed path) AND S3 (batch path).

Kafka and S3 are two separate systems; a write to both is NOT atomic.
Behaviour per sink (no silent loss, at-least-once, event_id makes re-sends harmless):

  S3     event is appended to the local S3Spool first (durable on disk), then the sealed
         file is uploaded. Upload failure -> file stays in spool/s3/ready and is retried
         with exponential backoff (max 60 s). Same object key on retry = idempotent.
  Kafka  idempotent producer (acks=all) with the client's own retries. If a message still
         fails (delivery timeout, queue full) it is appended to spool/kafka and replayed
         oldest-first. A replayed message may be a duplicate if the original was in fact
         delivered; downstream dedupe by event_id removes it.

A "partial write" (one sink ok, the other failed) is therefore always repaired by the
spool and counted in metrics (kafka_spooled, s3_upload_failures).
"""
from __future__ import annotations

import logging
import os
import time
from collections import Counter

from producer.spool import KafkaSpool, S3Spool
from producer.validation import to_json

log = logging.getLogger("eventguard.dual_writer")


class KafkaSink:
    """Thin wrapper around confluent_kafka.Producer so tests can swap in a fake."""

    def __init__(self, bootstrap: str, client_id: str):
        from confluent_kafka import Producer  # imported lazily so unit tests don't need it

        self._p = Producer({
            "bootstrap.servers": bootstrap,
            "client.id": client_id,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 50,
            "delivery.timeout.ms": 30000,  # give up after 30 s and spool to disk
            "queue.buffering.max.messages": 200000,
        })

    def produce(self, topic: str, key: str | None, value: str, on_result) -> None:
        """on_result(ok: bool, error: str|None). Raises BufferError if the local queue is full."""
        def cb(err, _msg):
            on_result(err is None, None if err is None else str(err))

        self._p.produce(topic, key=key, value=value.encode("utf-8"), on_delivery=cb)

    def poll(self, timeout: float = 0) -> None:
        self._p.poll(timeout)

    def flush(self, timeout: float) -> int:
        return self._p.flush(timeout)


class S3Uploader:
    def __init__(self, bucket: str, endpoint_url: str, region: str):
        import boto3  # lazy import for the same reason as above
        from botocore.config import Config

        self.bucket = bucket
        self._s3 = boto3.client(
            "s3",
            endpoint_url=endpoint_url or None,
            region_name=region,
            config=Config(retries={"max_attempts": 3, "mode": "standard"},
                          connect_timeout=5, read_timeout=20),
        )

    def put(self, key: str, path: str) -> None:
        with open(path, "rb") as fh:
            self._s3.put_object(Bucket=self.bucket, Key=key, Body=fh.read(),
                                ContentType="application/x-ndjson")


class DualWriter:
    def __init__(self, kafka, uploader, s3_spool: S3Spool, kafka_spool: KafkaSpool,
                 topic: str, dlq_topic: str, metrics: Counter | None = None,
                 clock=time.monotonic, replay_interval_seconds: float = 15.0,
                 uploads_per_tick: int = 20):
        self.kafka = kafka
        self.uploader = uploader
        self.s3_spool = s3_spool
        self.kafka_spool = kafka_spool
        self.topic = topic
        self.dlq_topic = dlq_topic
        self.metrics = metrics if metrics is not None else Counter()
        self.clock = clock
        self.replay_interval = replay_interval_seconds
        self.uploads_per_tick = uploads_per_tick
        self._s3_backoff_until = 0.0
        self._s3_backoff = 1.0
        self._next_replay = 0.0
        # Result of the latest Kafka delivery. Replays wait until Kafka has accepted a message
        # again, so an outage never blocks the producer loop inside flush().
        self._kafka_ok = True

    # ---------- writes ----------
    def write(self, event: dict) -> None:
        """Send one validated event to both sinks."""
        line = to_json(event)
        self.s3_spool.append(event, line)  # durable first
        self.metrics["s3_spooled_events"] += 1
        self._send(self.topic, event["zone_id"], line)

    def write_dlq(self, record: dict) -> None:
        self._send(self.dlq_topic, record.get("reason_code"), to_json(record))
        self.metrics["dlq_sent"] += 1

    def _send(self, topic: str, key, value: str) -> None:
        def on_result(ok, err):
            self._kafka_ok = ok
            if ok:
                self.metrics["kafka_delivered"] += 1
            else:
                self.metrics["kafka_failed"] += 1
                self.metrics["kafka_spooled"] += 1
                log.warning("kafka delivery failed, spooling: %s", err)
                self.kafka_spool.append(topic, key, value)

        try:
            self.kafka.produce(topic, key, value, on_result)
        except BufferError:
            self.kafka.poll(1.0)  # let the client drain, then try once more
            try:
                self.kafka.produce(topic, key, value, on_result)
            except BufferError:
                self.metrics["kafka_spooled"] += 1
                self.kafka_spool.append(topic, key, value)

    # ---------- background work, called every loop iteration ----------
    def tick(self) -> None:
        self.kafka.poll(0)
        self.s3_spool.flush_os_buffers()
        self.s3_spool.rotate_due()
        self.upload_ready()
        if self._kafka_ok and self.clock() >= self._next_replay:
            self._next_replay = self.clock() + self.replay_interval
            self.replay_kafka_spool()

    def upload_ready(self, limit: int | None = None) -> int:
        if self.clock() < self._s3_backoff_until:
            return 0
        done = 0
        for key, path in self.s3_spool.ready_files()[: limit or self.uploads_per_tick]:
            try:
                self.uploader.put(key, path)
            except Exception as exc:  # any S3/network error: keep the file, back off
                self.metrics["s3_upload_failures"] += 1
                self._s3_backoff_until = self.clock() + self._s3_backoff
                log.warning("s3 upload failed for %s, retry in %.0fs: %s", key, self._s3_backoff, exc)
                self._s3_backoff = min(self._s3_backoff * 2, 60.0)
                return done
            with open(path, "rb") as fh:
                self.metrics["s3_events_uploaded"] += sum(1 for _ in fh)
            os.remove(path)
            self.metrics["s3_files_uploaded"] += 1
            self._s3_backoff = 1.0
            done += 1
        return done

    def replay_kafka_spool(self, flush_timeout: float = 10.0) -> int:
        """Replay spooled Kafka messages oldest-first. Stops at the first failing segment."""
        self.kafka_spool.rotate()
        replayed = 0
        for seg in self.kafka_spool.closed_segments():
            failures = []
            records = list(self.kafka_spool.read(seg))
            for topic, key, value in records:
                try:
                    self.kafka.produce(topic, key, value,
                                       lambda ok, err: None if ok else failures.append(err))
                except BufferError as exc:
                    failures.append(str(exc))
                    break
            remaining = self.kafka.flush(flush_timeout)
            if failures or remaining:
                self._kafka_ok = False
                log.warning("kafka spool replay of %s failed (%d errors), will retry", seg, len(failures))
                return replayed
            os.remove(seg)
            self.metrics["kafka_spool_torn_lines"] = self.kafka_spool.torn_lines_skipped
            replayed += len(records)
            self.metrics["kafka_replayed"] += len(records)
        return replayed

    def close(self) -> None:
        """Graceful shutdown: drain Kafka, seal and try to upload every S3 file."""
        remaining = self.kafka.flush(30)
        if remaining:
            log.warning("%d kafka messages still in flight at shutdown", remaining)
        self.s3_spool.seal_all()
        self._s3_backoff_until = 0.0
        self.upload_ready(limit=10_000)
        self.kafka_spool.rotate()
