"""Transformations used by BOTH the speed layer and the batch layer.

Because stream_job.py and batch_job.py call the same validated() / parse_valid() /
aggregate() functions, identical input gives identical aggregates in both layers
(tests/test_windows.py proves it). The only intended difference is deduplication:
  - stream: watermark-bounded dropDuplicatesWithinWatermark (state cannot grow forever)
  - batch : exact row_number() over every event_id in the range
"""
from __future__ import annotations

import os
from datetime import timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from jobs import shared_schema as S
from producer.validation import validate_json


def _reject(raw, received_at=None):
    if received_at is not None and received_at.tzinfo is None:
        received_at = received_at.replace(tzinfo=timezone.utc)  # Spark hands back naive UTC
    return validate_json(raw, received_at)  # None or (reason_code, detail)


_validate_udf = F.udf(_reject, S.REJECTION_SCHEMA)


def validated(df: DataFrame, value_col: str = "value", received_col: str | None = None) -> DataFrame:
    """Adds reject_reason / reject_detail (null when the record satisfies the contract).
    Uses the exact Python validator the producer uses. received_col (the Kafka record
    timestamp in the stream) also rejects events claiming to be in the future relative to
    when they arrived, so a bad clock cannot push the watermark forward."""
    received = F.col(received_col) if received_col else F.lit(None).cast("timestamp")
    return (df.withColumn("_rej", _validate_udf(F.col(value_col), received))
              .withColumn("reject_reason", F.col("_rej.reason_code"))
              .withColumn("reject_detail", F.col("_rej.detail"))
              .drop("_rej"))


def parse_valid(df: DataFrame, value_col: str = "value", keep=()) -> DataFrame:
    """Valid rows only, parsed with the explicit EVENT_SCHEMA and typed timestamps."""
    e = F.from_json(F.col(value_col), S.EVENT_SCHEMA)
    return (df.where(F.col("reject_reason").isNull())
              .select(e.alias("e"), *[F.col(c) for c in keep], F.col(value_col).alias("raw_value"))
              .select("e.*", *keep, "raw_value")
              .withColumn("event_time", F.to_timestamp("event_time", S.TIMESTAMP_FORMAT_SPARK))
              .withColumn("produced_at", F.to_timestamp("produced_at", S.TIMESTAMP_FORMAT_SPARK)))


def dedupe_stream(df: DataFrame) -> DataFrame:
    """Speed layer: drop repeated event_ids seen within the watermark."""
    return df.withWatermark("event_time", S.WATERMARK_DELAY).dropDuplicatesWithinWatermark(["event_id"])


def dedupe_batch(df: DataFrame) -> DataFrame:
    """Batch layer: keep exactly one row per event_id (earliest produced_at, then raw text
    as a deterministic tie-break if two copies differ)."""
    w = Window.partitionBy("event_id").orderBy(F.col("produced_at").asc(), F.col("raw_value").asc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def aggregate(df: DataFrame) -> DataFrame:
    """1-minute tumbling event-time windows per (venue, zone, source_type).

    total_entries        = SUM(count_delta) for entry / vehicle_in
    total_exits          = SUM(count_delta) for exit / vehicle_out
    net_occupancy_change = total_entries - total_exits
    avg_queue_length     = AVG(queue_length) over queue_sample events, 3 dp
    avg_wait_seconds     = AVG(wait_seconds) over queue_sample events, 3 dp
                           (computed in DECIMAL so the result does not depend on row order)
    max_occupancy        = MAX(occupancy) over occupancy_sample events
    event_count          = COUNT(*) of distinct valid events in the window
    """
    is_in = F.col("event_type").isin(*S.ENTRY_EVENT_TYPES)
    is_out = F.col("event_type").isin(*S.EXIT_EVENT_TYPES)
    g = df.groupBy(F.window("event_time", S.WINDOW_DURATION).alias("w"),
                   "venue_id", "zone_id", "source_type")
    out = g.agg(
        F.coalesce(F.sum(F.when(is_in, F.col("count_delta"))), F.lit(0)).cast("long").alias("total_entries"),
        F.coalesce(F.sum(F.when(is_out, F.col("count_delta"))), F.lit(0)).cast("long").alias("total_exits"),
        F.round(F.avg(F.col("queue_length").cast("decimal(12,3)")), 3).cast("double").alias("avg_queue_length"),
        F.round(F.avg(F.col("wait_seconds").cast("decimal(12,3)")), 3).cast("double").alias("avg_wait_seconds"),
        F.max("occupancy").alias("max_occupancy"),
        F.count(F.lit(1)).cast("long").alias("event_count"),
    )
    return (out.withColumn("window_start", F.col("w.start"))
               .withColumn("window_end", F.col("w.end"))
               .withColumn("net_occupancy_change", F.col("total_entries") - F.col("total_exits"))
               .select(*S.AGG_COLUMNS))


def spark_session(app_name: str, master: str | None = None) -> SparkSession:
    """SparkSession with UTC, small shuffle and S3A settings from the environment."""
    b = (SparkSession.builder.appName(app_name)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
         .config("spark.sql.streaming.stateStore.stateSchemaCheck", "true")
         .config("spark.ui.showConsoleProgress", "false"))
    if master:
        b = b.master(master)
    endpoint = os.environ.get("S3_ENDPOINT_URL", "")
    if endpoint:  # S3-compatible endpoint (local-s3 profile) for offline development
        b = (b.config("spark.hadoop.fs.s3a.endpoint", endpoint)
              .config("spark.hadoop.fs.s3a.path.style.access", "true")
              .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https")).lower()))
    else:
        region = os.environ.get("AWS_REGION", "us-east-1")
        b = b.config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
    # Credentials: S3A's default chain reads AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY /
    # AWS_SESSION_TOKEN from the environment, or the EC2 instance profile (LabInstanceProfile).
    if os.environ.get("AWS_SESSION_TOKEN"):
        b = b.config("spark.hadoop.fs.s3a.aws.credentials.provider",
                     "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        b = (b.config("spark.hadoop.fs.s3a.access.key", os.environ.get("AWS_ACCESS_KEY_ID", ""))
              .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", ""))
              .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"]))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark
