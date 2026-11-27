"""Sends Main Stage occupancy estimates through the SAME contract and DualWriter as the
producer: validated, written to Kafka and to S3, invalid ones to the dead-letter topic.

The CV adapter is an optional source. It can run:
  - in Compose (mock mode, profile "cv"), reaching kafka:9092 and S3 like the producer;
  - on a laptop with a GPU, reaching Kafka through an SSH tunnel to 127.0.0.1:29092
    (KAFKA_BOOTSTRAP=localhost:29092) and S3 with the Learner Lab credentials.
"""
from __future__ import annotations

import logging
import uuid
from collections import Counter
from datetime import datetime, timezone

from producer.config import ProducerConfig
from producer.event_schema import format_ts, make_event
from producer.validation import to_json, validate

log = logging.getLogger("eventguard.cv_adapter")

ZONE = "STAGE_MAIN"


class EventSender:
    def __init__(self, cfg: ProducerConfig, writer, device_id: str = "STAGE_CAM_01"):
        self.cfg = cfg
        self.writer = writer
        self.device_id = device_id
        self.metrics: Counter = writer.metrics

    def send(self, occupancy: int, observed_at: datetime | None = None) -> bool:
        now = datetime.now(timezone.utc)
        event = make_event(zone_id=ZONE, event_type="occupancy_sample", device_id=self.device_id,
                           event_time=observed_at or now, produced_at=now,
                           venue_id=self.cfg.venue_id, occupancy=int(occupancy))
        self.metrics["generated"] += 1
        rejection = validate(event, received_at=now)
        if rejection:
            self.metrics["invalid"] += 1
            self.writer.write_dlq({"dlq_id": str(uuid.uuid4()), "stage": "cv_adapter",
                                   "reason_code": rejection[0], "detail": rejection[1],
                                   "event_id": event["event_id"], "raw_payload": to_json(event),
                                   "rejected_at": format_ts(now)})
            return False
        self.metrics["valid"] += 1
        self.writer.write(event)
        return True


def build_sender(cfg: ProducerConfig) -> EventSender:
    from producer.dual_writer import DualWriter, KafkaSink, S3Uploader
    from producer.spool import KafkaSpool, S3Spool

    s3_spool = S3Spool(cfg.spool_dir, cfg.s3_prefix, cfg.producer_id, cfg.s3_flush_seconds, cfg.s3_flush_max_events)
    s3_spool.recover()
    writer = DualWriter(KafkaSink(cfg.kafka_bootstrap, cfg.producer_id),
                        S3Uploader(cfg.s3_bucket, cfg.s3_endpoint_url, cfg.aws_region),
                        s3_spool, KafkaSpool(cfg.spool_dir), cfg.topic, cfg.dlq_topic)
    return EventSender(cfg, writer)
