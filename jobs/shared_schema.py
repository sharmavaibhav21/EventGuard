"""Explicit Spark schemas and settings shared by stream_job.py and batch_job.py.

No schema inference anywhere: Kafka values and S3 lines are parsed with EVENT_SCHEMA.
Timestamps are kept as strings here and converted with TIMESTAMP_FORMAT_SPARK after
the shared Python validator has proven they match the contract format.
"""
from __future__ import annotations

import os
import time

# Spark returns timestamps to Python in the process's local time zone. Force UTC
# everywhere so what we write to Postgres is exactly the event-time window.
os.environ["TZ"] = "UTC"
time.tzset()

from pyspark.sql import types as T  # noqa: E402

from producer.event_schema import TIMESTAMP_FORMAT_SPARK  # noqa: E402,F401

JOB_VERSION = os.environ.get("JOB_VERSION", "1.0.0")

WINDOW_DURATION = os.environ.get("WINDOW_DURATION", "1 minute")
WATERMARK_DELAY = os.environ.get("WATERMARK_DELAY", "2 minutes")
WATERMARK_SECONDS = int(os.environ.get("WATERMARK_SECONDS", "120"))

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType(), False),
    T.StructField("schema_version", T.IntegerType(), False),
    T.StructField("event_time", T.StringType(), False),
    T.StructField("produced_at", T.StringType(), False),
    T.StructField("venue_id", T.StringType(), False),
    T.StructField("zone_id", T.StringType(), False),
    T.StructField("device_id", T.StringType(), False),
    T.StructField("source_type", T.StringType(), False),
    T.StructField("event_type", T.StringType(), False),
    T.StructField("count_delta", T.IntegerType(), True),
    T.StructField("queue_length", T.IntegerType(), True),
    T.StructField("wait_seconds", T.DoubleType(), True),
    T.StructField("occupancy", T.IntegerType(), True),
    T.StructField("is_synthetic", T.BooleanType(), False),
])

# Dead-letter record written by the producer / CV adapter to the eventguard-dlq topic.
DLQ_SCHEMA = T.StructType([
    T.StructField("dlq_id", T.StringType(), False),
    T.StructField("stage", T.StringType(), False),
    T.StructField("reason_code", T.StringType(), False),
    T.StructField("detail", T.StringType(), True),
    T.StructField("event_id", T.StringType(), True),
    T.StructField("raw_payload", T.StringType(), True),
    T.StructField("rejected_at", T.StringType(), False),
])

REJECTION_SCHEMA = T.StructType([
    T.StructField("reason_code", T.StringType(), False),
    T.StructField("detail", T.StringType(), True),
])

# Output grain and column order of speed_aggregates / batch_aggregates.
KEY_COLUMNS = ["window_start", "venue_id", "zone_id", "source_type"]
AGG_COLUMNS = [
    "window_start", "window_end", "venue_id", "zone_id", "source_type",
    "total_entries", "total_exits", "net_occupancy_change",
    "avg_queue_length", "avg_wait_seconds", "max_occupancy", "event_count",
]

ENTRY_EVENT_TYPES = ("entry", "vehicle_in")
EXIT_EVENT_TYPES = ("exit", "vehicle_out")
