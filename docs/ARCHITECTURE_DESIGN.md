# EventGuard: Architecture & Technical Design

EventGuard uses the **Lambda architecture**. Every accepted event is written to two places: an immutable raw archive in S3, which the batch layer reads, and a Kafka topic, which the speed layer reads. Each layer computes the same aggregates. PostgreSQL serves a merged view in which batch results are authoritative up to a stored boundary and speed results fill the time after it. **All data is simulated.**

## 1. Layers

| Layer | Component | What it does |
|---|---|---|
| Sources | `producer/simulators/{gate,food_court,parking}.py`, `cv_adapter/` | Simulated gate entries/exits, food-court orders and queue samples, parking in/out plus occupancy samples, and Main Stage occupancy estimates (CV adapter; mock mode by default). |
| Ingest | `producer/producer.py`, `validation.py`, `dual_writer.py`, `spool.py` | Holds the configured rate (default 50 events/s). Injects duplicates, late, out-of-order and invalid events on request. Validates every event against contract v1, writes valid events to Kafka **and** S3, and sends invalid ones to the `eventguard-dlq` topic with a reason code. |
| Speed | `jobs/stream_job.py` (Spark Structured Streaming 3.5.1) | Reads Kafka, re-validates with the same Python validator, applies a 2-minute watermark, runs `dropDuplicatesWithinWatermark(event_id)` and aggregates 1-minute tumbling event-time windows. Upserts the results into `speed_aggregates` every 10 s. A second, stateless query writes per-micro-batch quality counts and the dead-letter records. |
| Batch | `scheduler/scheduler.py` → `jobs/batch_job.py` (Spark batch) | Hourly, or on demand. Reads the S3 partitions for a time range, validates, removes duplicates exactly with `row_number()`, runs **the same `aggregate()` function**, then replaces that range in `batch_aggregates` and advances `merge_boundary` in a single transaction. |
| Serving | PostgreSQL 15.7, `db/init/*.sql` | Base tables, the merged view `v_aggregates_merged`, derived views, the alerts function and operational metadata. |
| BI | Apache Superset 4.0.2 | Reads **only** the `v_*` views through the read-only role `bi_reader`. Ten charts, auto-refresh every 10 s. |

Diagrams: `docs/diagrams/lambda_architecture.mmd` (full system) and `docs/diagrams/merge_boundary.mmd`.

```mermaid
flowchart LR
    SIM[Simulators + CV adapter] --> PRD[Producer: validate + dual_writer + spool]
    PRD -->|every event| K[[Kafka eventguard-events]]
    PRD -->|every event, batched JSONL| S3[(S3 raw/events/dt=/hr=)]
    PRD -->|invalid| DLQ[[eventguard-dlq]]
    K --> STR[Spark Structured Streaming] --> SA[(speed_aggregates)]
    DLQ --> STR
    S3 --> BAT[Spark batch, scheduled] --> BA[(batch_aggregates)]
    BAT --> MB[(merge_boundary)]
    SA & BA & MB --> MV{{v_aggregates_merged}} --> SUP[Superset]
```

```mermaid
flowchart LR
    A["windows in [coverage_start, boundary)"] -->|served from| BA[(batch_aggregates)]
    B["windows at/after boundary, or before coverage_start"] -->|served from| SA[(speed_aggregates)]
    BA --> M{{v_aggregates_merged}}
    SA --> M
```

## 2. Data flow, step by step

1. A simulator builds a contract-shaped event (`event_schema.make_event`) with a UUID `event_id`, `event_time` set to when it happened and `produced_at` set to when it was emitted.
2. `validation.validate()` checks it. If it fails, a DLQ record (`dlq_id`, `reason_code`, `detail`, `raw_payload`) goes to `eventguard-dlq`, and the stream job later stores it in `rejected_events`.
3. If it passes, `DualWriter.write()` first appends the event to the on-disk S3 spool file for its **event-time** hour, then sends it to Kafka (key = `zone_id`, so each zone keeps its order inside one partition).
4. Every `S3_FLUSH_SECONDS` (60 s) or every 5,000 events, a spool file is sealed and uploaded as one object: `raw/events/dt=YYYY-MM-DD/hr=HH/part-<producer>-<utc>-<rand>.jsonl`. At 50 events/s that is about 1 MB per object, so S3 never holds one tiny file per event.
5. The speed layer reads Kafka continuously. The batch layer reads S3 on its schedule.

## 3. Delivery guarantees

The two writes are **not** one atomic transaction, and EventGuard does not claim exactly-once delivery end to end. What it guarantees is **at-least-once delivery to each sink, plus idempotent processing keyed by `event_id`**, so a re-sent event never changes a result.

| Hop | Guarantee | How |
|---|---|---|
| Producer → S3 | At-least-once, durable before upload | Events are appended to a local file first. A failed upload keeps the file and retries it with exponential backoff (1 s up to 60 s) under the **same object key**, so a retry overwrites the object with identical bytes. After a crash, `S3Spool.recover()` seals the leftover files; only a half-written last line can be lost, and that is counted (`s3_partial_lines_dropped`). |
| Producer → Kafka | At-least-once | Idempotent producer (`acks=all`, `enable.idempotence=true`, lz4 compression). A message that still fails after 30 s goes into `spool/kafka/` and is replayed oldest-first. A replay can duplicate a message whose acknowledgement was lost; downstream dedupe removes it. |
| Kafka → speed | Effectively-once per window value | Offsets live in the Spark checkpoint. Speed output is an **upsert of the full window value** (update mode), so replaying a micro-batch writes the same numbers again. |
| S3 → batch | Exact | The batch job recomputes from raw data and replaces whole ranges, so a rerun produces an identical table. |
| Partial write (one sink OK, the other failed) | Repaired | The spool retries the failed side. It is counted in `kafka_spooled` / `s3_upload_failures`, and any remaining difference shows in `v_batch_speed_correction`. |

## 4. Watermark and late-data policy

- **Window:** 1-minute tumbling windows on `event_time`, grouped by `(venue_id, zone_id, source_type)`.
- **Watermark:** 2 minutes (`WATERMARK_DELAY`). Spark's watermark is `max(event_time seen) − 2 min`.
- **Within the watermark** (out-of-order events, up to 2 minutes late): they still count in the speed layer.
- **Beyond the watermark**: the speed layer drops them, which is Spark's documented behaviour. They are **not lost**: they are in S3, so the next batch run counts them and the merged view switches those windows to the batch value. This is the Lambda correction, and it is visible in the *Batch vs speed correction* chart.
- **How many were late:** each speed micro-batch records `late_beyond_watermark` (Kafka record timestamp − `event_time` > 120 s) in `quality_metrics`, and the stream log reports Spark's own `numRowsDroppedByWatermark`.
- **Spark ≥ 3.4 detail:** with two stateful operators (dedupe, then aggregation), late rows are filtered using the watermark of the *previous* micro-batch. Lateness therefore takes effect one trigger (10 s) later than you might expect. `tests/test_windows.py` documents and tests this.

**Worked example.** Events for 10:10:00–10:10:04 arrive, so the watermark becomes 10:08:04. An event whose `event_time` is 10:01:00 then arrives at 10:10:30, nine minutes late.
- Speed: the 10:01 window was finalised long ago and the event falls below the watermark, so it is dropped and `speed_aggregates` keeps the old count (an undercount).
- S3: the event is written to `dt=…/hr=10/`, because partitions are chosen by event time.
- Next batch run covering 10:00–11:00: the window 10:01 gets `event_count + 1`. `v_aggregates_merged` serves the batch row, and `v_batch_speed_correction` shows `+1` for 10:01.

## 5. Merge-boundary rules

`merge_boundary` holds one row: `coverage_start`, `boundary` (both minute-aligned, enforced by CHECK constraints) and `last_run_id`.

```sql
-- batch where it is authoritative
SELECT ... , 'batch' FROM batch_aggregates b JOIN merge_boundary m ON m.id = 1
WHERE b.window_start >= m.coverage_start AND b.window_end <= m.boundary
UNION ALL
-- speed everywhere else
SELECT ... , 'speed' FROM speed_aggregates s LEFT JOIN merge_boundary m ON m.id = 1
WHERE m.id IS NULL OR s.window_start >= m.boundary OR s.window_end <= m.coverage_start;
```

- **No overlap:** the two predicates are complementary for 1-minute windows, because the boundary falls on a whole minute.
- **No gap:** each scheduled run starts at `min(previous boundary, end − lookback)`, so coverage stays one contiguous interval. A manual run whose range does not touch that interval writes its rows but **does not move the boundary** (`pg_writer.replace_batch_range`), so the merged view keeps serving speed rows there.
- **No double count:** each window has exactly one source. `smoke_test.sh` checks `count(*) = count(DISTINCT key)` on the live view.
- **Failed batch:** the replace and the boundary update share one transaction, so a failure rolls both back. The boundary stays where it was, speed keeps filling, and `processing_runs` records `FAILED` with the error.
- **Batch says zero:** if speed counted events in a covered window and batch found none, batch wins and the correction view shows the negative difference.
- **Time zones:** everything is UTC end to end (`TZ=UTC` in every container, `SET TIME ZONE 'UTC'` on every connection, Spark session time zone UTC). Superset displays UTC.

**Timeline example** (hourly batch, 5-minute safety lag):

| Wall clock | Batch run range | coverage_start → boundary | Window 10:30 served from |
|---|---|---|---|
| 10:40 | none yet | none | speed |
| 11:05 | first run: [11:00 − 24 h, 11:00) | 11:00 (prev day) → 11:00 | batch |
| 11:40 | none | → 11:00 | batch; 11:30 from speed |
| 12:05 | [min(11:00, 12:00 − 3 h) = 09:00, 12:00) | → 12:00 | batch (recomputed; late events since added) |

## 6. Failure scenarios

| Failure | What happens | Recovery |
|---|---|---|
| Kafka down | Producer deliveries time out after 30 s and go to `spool/kafka/`; S3 writes continue. The stream job retries its connection, and Compose restarts it if it exits. | Kafka comes back: the spool is replayed oldest-first and the stream resumes from its checkpoint offsets. Events spooled for more than 2 minutes count as late in the speed layer, and batch corrects them. |
| S3 down or credentials expired | Sealed files stay in `spool/s3/ready/` and retry with backoff. Kafka keeps flowing. The batch run fails (`FAILED` in `processing_runs`) and the boundary does not move. If S3 is readable but has **no** raw events for a range in which the speed layer counted events (wrong bucket or prefix, uploads still spooled), the batch job refuses to replace the range instead of serving zeros. | Refresh the credentials in `.env` and run `docker compose up -d producer batch-scheduler`. Spooled files upload under their original keys, and the next batch run covers the gap. |
| Spark stream restart or crash | The query restarts from `data/checkpoints/speed` (offsets plus window and dedupe state). | Automatic (`restart: unless-stopped`). Replayed micro-batches upsert the same values. Tested in `test_stream_restart_resumes_from_checkpoint`. |
| Postgres down | The speed `foreachBatch` fails, the query stops, and the container exits and restarts. Kafka retains the data. Batch runs fail without moving the boundary. | Postgres back: the stream reprocesses from the last committed checkpoint, the upserts are idempotent, and the batch catches up on its next run. |
| Producer crash | Up to the last OS-flushed line is safe in the S3 spool. In-flight Kafka messages may be lost from Kafka only. | On restart, `recover()` seals and uploads the files. Events that never reached Kafka are still in S3, and batch counts them. |
| Batch job fails mid-write | Transaction rolled back. Bookkeeping after the commit (rejected rows, metrics, alerts) is best-effort and cannot turn a committed run into a failed one. | The scheduler retries after `BATCH_RETRY_SECONDS` (60 s) instead of waiting a full interval; or run `scheduler --once`. |

## 7. Idempotency strategy

| Write | Key / method |
|---|---|
| S3 object | Fixed object key per spool file; retries overwrite it with identical bytes. Raw data is append-only and never edited. |
| `speed_aggregates` | PK `(window_start, venue_id, zone_id, source_type)`, `ON CONFLICT DO UPDATE` with the full window value. |
| `batch_aggregates` | `DELETE` the range, then `INSERT`, in one transaction under `pg_advisory_xact_lock`. The table has no run-id or timestamp columns, so a rerun is byte-identical (`scripts/test_batch_rerun.sh` compares md5). |
| `rejected_events` | PK `rejection_id` = `dlq_id`, `stream:<topic>:<partition>:<offset>`, or `batch:<sha256(raw)>`; `ON CONFLICT DO NOTHING`. |
| `quality_metrics` | PK `(job, run_id, metric_name)`. The speed `run_id` is built from the micro-batch's starting offsets, so a replay hits the same key. |
| `alerts` | `refresh_alerts()` deletes and recomputes the last 6 hours in one locked transaction. |

## 8. Capacity planning

Measured: a canonical JSON event averages **364 bytes** (`max 373`) over 20,000 simulated events. Allowing for the Kafka record and batch overhead, take **S = 450 bytes** per event.

**Kafka disk, 7-day retention:** `D = R × S × 604,800`

- R = 50 events/s, S = 450 B → D = 50 × 450 × 604,800 = **13.6 GB** for one replica, uncompressed.
- The DLQ (1% of events) adds about 0.2 GB.
- With the producer's lz4 compression, JSON of this shape typically shrinks to 20–30% of its size; gzip measured 8%. That gives about **3–4 GB** on disk.
- Safety margin ×1.5 on the uncompressed worst case: **~21 GB**. Recommendation: a **40 GB gp3** root volume (OS ~8 GB, images ~5 GB, Kafka worst case 21 GB, Postgres plus logs ~2 GB, rest headroom). 30 GB is enough with compression but leaves no margin.
- Realistic Learner Lab use (4-hour sessions): 50 × 450 × 14,400 = **324 MB per session**.

**S3:** 364 B × 50 × 86,400 = **1.57 GB per day** of JSONL, about 47 GB for 30 days (~$1.10 per month at $0.023/GB). At about 60–120 PUTs per hour, request costs are negligible. Objects are ~1 MB each.

**PostgreSQL:** 8 zone keys × 1,440 windows per day ≈ 11.5k rows per day in each of speed and batch (~5 MB per day with indexes). Rejected events at 1% of 4.32 M per day ≈ 43k rows (~25 MB). `quality_metrics` ≈ 60k rows per day (~10 MB). Total **about 40–50 MB per day**.

**Memory on a t3.xlarge (16 GB):** container limits are Kafka 1 GB (heap 768 MB), Postgres 1 GB, Superset 1.5 GB, stream job 2.5 GB, batch 2.5 GB, producer 0.4 GB, CV adapter 0.25 GB, which comes to about 9.2 GB, plus ~1.5 GB for the OS and Docker. Each Spark job runs in `local[2]` mode, so the batch job never waits for cores held by the stream job. `bootstrap_ec2.sh` adds 4 GB of swap as a safety net. This is a single-host educational deployment, not a production-grade one.

**Learner Lab budget:** a t3.xlarge costs about $0.17 per hour, so 80 hours of work is about $13, plus ~$3.20 per month for a 40 GB gp3 volume. Stop the instance when you are not using it (`RUNBOOK.md`, cleanup).

## 9. Security

- Only port 8088 (Superset) and 22 (SSH) are open in the security group, both restricted to your IP `/32`. Kafka (29092), Postgres, the Spark UIs (4040/4041) and the offline local-S3 server bind to `127.0.0.1` and are reached through an SSH tunnel.
- Superset connects with `bi_reader`, which is read-only (`default_transaction_read_only`, 30 s statement timeout) and can `SELECT` the `v_*` views only. The connection is not exposed in SQL Lab, and PUBLIC cannot call the advisory-lock functions the pipeline uses to serialise writes. `smoke_test.sh` checks the role's permissions.
- No secrets in Git: `.env` is git-ignored and created with random hex secrets by `start.sh` (`chmod 600`). `.env.example` holds placeholders only. AWS credentials come from the instance profile or from temporary Learner Lab keys in `.env`.
- Every image and library is pinned. Connector JARs are checked against Maven Central SHA-1s at build time. Containers run as non-root uid 1000 where the image allows it.
