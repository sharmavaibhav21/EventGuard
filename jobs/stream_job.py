"""Speed layer: Kafka -> validate -> watermark + dedupe -> 1-minute windows -> Postgres.

Two streaming queries, each with its own checkpoint (restart-safe):

  speed    eventguard-events -> validated -> parsed -> withWatermark(2 min)
           -> dropDuplicatesWithinWatermark(event_id) -> aggregate() -> upsert speed_aggregates
           Events older than the watermark are dropped here BY DESIGN; the batch layer
           counts them later from S3 (the Lambda correction).

  quality  eventguard-events + eventguard-dlq (stateless) -> per micro-batch counts
           (valid / invalid / late_beyond_watermark / duplicates_in_batch) -> quality_metrics,
           invalid records and DLQ records -> rejected_events.

Run: spark-submit jobs/stream_job.py   (settings from environment, see .env.example)
"""
from __future__ import annotations

import logging
import os
import time
import uuid

from jobs import shared_schema as S  # first: forces UTC
from jobs import pg_writer
from jobs.shared_transformations import aggregate, dedupe_stream, parse_valid, spark_session, validated
from producer import jsonlog
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

log = logging.getLogger("eventguard.stream_job")

PG_DSN = os.environ.get("PG_DSN", "")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("TOPIC", "eventguard-events")
DLQ_TOPIC = os.environ.get("DLQ_TOPIC", "eventguard-dlq")
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/data/checkpoints")
TRIGGER = os.environ.get("STREAM_TRIGGER", "10 seconds")
MAX_OFFSETS_PER_TRIGGER = os.environ.get("MAX_OFFSETS_PER_TRIGGER", "50000")
PROGRESS_LOG_SECONDS = int(os.environ.get("PROGRESS_LOG_SECONDS", "30"))


# ---------------------------------------------------------------- speed query
def speed_pipeline(source: DataFrame) -> DataFrame:
    """source must have a string column `value` (and `timestamp` when it comes from Kafka).
    Shared with tests (file source)."""
    received = "timestamp" if "timestamp" in source.columns else None
    return aggregate(dedupe_stream(parse_valid(validated(source, received_col=received))))


def make_speed_writer(dsn: str, run_id: str):
    def write(batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.collect()  # at most (zones x open windows) rows: small
        conn = pg_writer.connect(dsn)
        try:
            n = pg_writer.upsert_speed(conn, rows)
            pg_writer.refresh_alerts(conn)
            pg_writer.run_heartbeat(conn, run_id, rows_out_delta=n, details={"last_speed_batch_id": batch_id})
        finally:
            conn.close()
        log.info({"msg": "speed_batch", "batch_id": batch_id, "windows_upserted": n})
    return write


# ---------------------------------------------------------------- quality query
def quality_rows(batch_df: DataFrame, topic: str, dlq_topic: str, watermark_seconds: int):
    """Pure function over one micro-batch -> (run_id, metrics, rejected_rows, period).
    Kept separate from Postgres so it can be unit-tested."""
    batch_df = batch_df.persist()
    try:
        offsets = (batch_df.groupBy("topic", "partition").agg(F.min("offset").alias("o"))
                   .orderBy("topic", "partition").collect())
        if not offsets:
            return None
        # content-addressed id: replaying the same micro-batch after a restart hits the same key
        run_id = "speed:" + ",".join(f"{r['topic']}/{r['partition']}:{r['o']}" for r in offsets)

        main = validated(batch_df.where(F.col("topic") == topic), received_col="timestamp")
        main = main.persist()
        invalid = (main.where(F.col("reject_reason").isNotNull())
                   .select("partition", "offset", "value", "timestamp", "reject_reason", "reject_detail")
                   .collect())
        valid = parse_valid(main, keep=("timestamp",))
        stats = valid.agg(
            F.count(F.lit(1)).alias("valid"),
            F.countDistinct("event_id").alias("distinct_ids"),
            F.sum(F.when(F.col("timestamp").cast("long") - F.col("event_time").cast("long") > watermark_seconds, 1)
                  .otherwise(0)).alias("late"),
            F.min("timestamp").alias("pmin"), F.max("timestamp").alias("pmax"),
        ).collect()[0]
        main.unpersist()

        dlq = (batch_df.where(F.col("topic") == dlq_topic)
               .select(F.from_json("value", S.DLQ_SCHEMA).alias("d"), "timestamp")
               .select("d.*", "timestamp").collect())

        rejected = [(f"stream:{topic}:{r['partition']}:{r['offset']}", "stream_job", r["reject_reason"],
                     r["reject_detail"], None, r["value"], r["timestamp"]) for r in invalid]
        dlq_bad = 0
        for d in dlq:
            if d["dlq_id"] is None or d["reason_code"] is None:
                dlq_bad += 1  # unreadable DLQ record: still counted, never silently dropped
                continue
            stage = d["stage"] if d["stage"] in ("producer", "cv_adapter") else "producer"
            rejected.append((d["dlq_id"], stage, d["reason_code"], d["detail"], d["event_id"],
                             d["raw_payload"], d["timestamp"]))
        valid_n = stats["valid"] or 0
        metrics = {
            "received": valid_n + len(invalid),
            "valid": valid_n,
            "invalid": len(invalid),
            "duplicates_in_batch": valid_n - (stats["distinct_ids"] or 0),
            "late_beyond_watermark": stats["late"] or 0,
            "dlq_records": len(dlq),
            "dlq_unreadable": dlq_bad,
        }
        return run_id, metrics, rejected, (stats["pmin"], stats["pmax"])
    finally:
        batch_df.unpersist()


def make_quality_writer(dsn: str):
    def write(batch_df: DataFrame, batch_id: int) -> None:
        result = quality_rows(batch_df, TOPIC, DLQ_TOPIC, S.WATERMARK_SECONDS)
        if result is None:
            return
        run_id, metrics, rejected, (pmin, pmax) = result
        conn = pg_writer.connect(dsn)
        try:
            pg_writer.insert_rejected(conn, rejected)
            pg_writer.upsert_metrics(conn, "speed", run_id, metrics, pmin, pmax)
        finally:
            conn.close()
        log.info({"msg": "quality_batch", "batch_id": batch_id, **metrics})
    return write


# ---------------------------------------------------------------- main
def kafka_source(spark, topics: str) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", topics)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")  # retention may delete old offsets; don't crash
            .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
            .load()
            .select(F.col("value").cast("string").alias("value"), "topic", "partition", "offset", "timestamp"))


def main() -> int:
    jsonlog.setup()
    if not PG_DSN:
        raise SystemExit("PG_DSN is required")
    spark = spark_session("eventguard-stream")
    run_id = f"stream-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{uuid.uuid4().hex[:6]}"
    conn = pg_writer.connect(PG_DSN)
    pg_writer.run_started(conn, run_id, "stream_job", S.JOB_VERSION,
                          {"window": S.WINDOW_DURATION, "watermark": S.WATERMARK_DELAY, "trigger": TRIGGER})
    conn.close()

    speed = (speed_pipeline(kafka_source(spark, TOPIC))
             .writeStream.queryName("speed")
             .outputMode("update")
             .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "speed"))
             .trigger(processingTime=TRIGGER)
             .foreachBatch(make_speed_writer(PG_DSN, run_id))
             .start())
    quality = (kafka_source(spark, f"{TOPIC},{DLQ_TOPIC}")
               .writeStream.queryName("quality")
               .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "quality"))
               .trigger(processingTime=TRIGGER)
               .foreachBatch(make_quality_writer(PG_DSN))
               .start())
    log.info({"msg": "stream_started", "run_id": run_id, "speed_query": speed.id, "quality_query": quality.id})

    try:
        while speed.isActive and quality.isActive:
            time.sleep(PROGRESS_LOG_SECONDS)
            p = speed.lastProgress
            if not p:
                continue
            src = (p.get("sources") or [{}])[0]
            progress = {
                "input_rows_per_sec": round(p.get("inputRowsPerSecond") or 0, 2),
                "processed_rows_per_sec": round(p.get("processedRowsPerSecond") or 0, 2),
                "batch_duration_ms": (p.get("durationMs") or {}).get("triggerExecution"),
                "watermark": (p.get("eventTime") or {}).get("watermark"),
                "state_rows": sum(o.get("numRowsTotal", 0) for o in p.get("stateOperators", [])),
                "late_rows_dropped": sum(o.get("numRowsDroppedByWatermark", 0) for o in p.get("stateOperators", [])),
                "kafka_lag_max": (src.get("metrics") or {}).get("maxOffsetsBehindLatest"),
                "kafka_lag_avg": (src.get("metrics") or {}).get("avgOffsetsBehindLatest"),
            }
            log.info({"msg": "stream_progress", **progress})
            try:
                c = pg_writer.connect(PG_DSN)
                pg_writer.run_heartbeat(c, run_id, details={"progress": progress})
                c.close()
            except Exception as exc:  # observability must not kill the stream
                log.warning({"msg": "heartbeat_failed", "error": str(exc)})
        # one query stopped: surface its error and exit non-zero so Compose restarts us
        for q in (speed, quality):
            if q.exception():
                raise RuntimeError(f"query {q.name} failed: {q.exception()}")
        return 0
    except Exception as exc:
        log.error({"msg": "stream_failed", "error": str(exc)[:2000]})
        try:
            c = pg_writer.connect(PG_DSN)
            pg_writer.run_finished(c, run_id, "FAILED", error=str(exc)[:4000])
            c.close()
        except Exception:
            pass
        return 1
    finally:
        for q in (speed, quality):
            if q.isActive:
                q.stop()


if __name__ == "__main__":
    raise SystemExit(main())
