# EventGuard: Technology Decision Log

Pinned versions: Python 3.11.9 · Apache Kafka 3.7.1 (KRaft) · Apache Spark 3.5.1 (PySpark, Java 17) · PostgreSQL 15.7 · Apache Superset 4.0.2 · SeaweedFS 3.68 (S3-compatible, offline development only) · confluent-kafka 2.4.0 · boto3/botocore 1.34.131 · psycopg2-binary 2.9.9 · hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262 · spark-sql-kafka-0-10 3.5.1 · pytest 8.2.2. No image or library uses `latest`.

---

### TDR-1: Lambda instead of Kappa
- **Context:** Operations staff need second-level numbers. Analysts need exact, corrected history. The assignment requires an S3 raw store, a scheduled batch recomputation and a merged view.
- **Decision:** Lambda. Every event goes to both S3 and Kafka, a speed layer and a batch layer compute the same aggregates, and the serving layer merges them at a stored boundary.
- **Alternatives:** Kappa, i.e. stream only, with a replay from Kafka to correct. That is simpler (one code path), but correction depends on Kafka retention (7 days), and it does not meet the brief's S3 batch requirement.
- **Consequences:** two code paths that could drift. We reduce that by sharing the transformation code (TDR-9) and testing parity. The merge boundary needs careful design (ARCHITECTURE_DESIGN §5).

### TDR-2: Kafka in KRaft mode (single broker)
- **Context:** We need a durable, replayable stream buffer that Spark can read with offsets.
- **Decision:** `apache/kafka:3.7.1` in combined broker+controller KRaft mode (no ZooKeeper). Topic `eventguard-events` has 3 partitions, keyed by `zone_id`. `retention.ms=604800000` (7 days). Auto topic creation is off; `kafka-init` creates the topics and re-asserts their retention on every start. A DLQ topic `eventguard-dlq` holds rejected records.
- **Alternatives:** Kafka with ZooKeeper (an extra service and deprecated); Redpanda (fine, but not Apache Kafka); Kinesis (managed, costs credits, and not allowed by the single-host constraint).
- **Consequences:** replication factor 1 means **no high availability**: losing the disk loses the stream. That is acceptable because S3 holds every event and the batch layer can rebuild everything. Three partitions allow up to three parallel consumers and keep each zone in order. The external listener is bound to 127.0.0.1 and reached through an SSH tunnel only.

### TDR-3: Spark 3.5.1 for both layers, in local mode
- **Context:** Structured Streaming with event-time windows, watermarks and checkpoints, plus a batch engine that can read S3.
- **Decision:** PySpark 3.5.1 on Python 3.11 + OpenJDK 17, in our own image (`jobs/Dockerfile`). Connector JARs are baked in and checked against SHA-1s. Each job runs `local[2]` inside its own container. There is no standalone master/worker.
- **Alternatives:** a Spark standalone cluster (master + worker), where the always-on stream would hold executor cores and the batch job would queue behind it, and two more JVMs would eat RAM on 16 GB; Flink (excluded by the brief, and a second engine); plain Python consumers (no watermarks or exactly-once state).
- **Consequences:** a simple, predictable footprint (~2.5 GB per job). It does not scale beyond one host, which is acceptable at 50 events/s. `dropDuplicatesWithinWatermark` needs Spark ≥ 3.5.

### TDR-4: PostgreSQL as the serving database
- **Context:** Small aggregate tables (thousands of rows per day), idempotent upserts, views for the merge logic, and something Superset can query.
- **Decision:** `postgres:15.7`. Tables have primary keys matching the aggregate grain, `ON CONFLICT` upserts, a transactional range replace for batch, a `CHECK`-enforced minute-aligned boundary, SQL views for serving, and a PL/pgSQL `refresh_alerts()`. Superset gets its own database and a read-only role that can see only the views.
- **Alternatives:** Cassandra/HBase (the classic Lambda serving stores; overkill and hard to query from BI); ClickHouse (excellent for analytics, but one more unfamiliar system).
- **Consequences:** a single node with no HA. Write volume is tiny, so it is not a bottleneck.

### TDR-5: S3 as the immutable raw store
- **Context:** The batch layer needs the complete, replayable history independent of Kafka retention.
- **Decision:** append-only JSON Lines files under `raw/events/dt=YYYY-MM-DD/hr=HH/`, partitioned by **event time**. Files are sealed every 60 s or 5,000 events (about 1 MB each). SeaweedFS (S3 API) stands in for S3 in offline development; MinIO was the first choice but its images are no longer publicly pullable (`COMPOSE_PROFILES=local-s3`).
- **Alternatives:** Parquet written by the producer (smaller and columnar, but the producer would need pyarrow and buffering, and a crash leaves a broken file rather than recoverable lines); HDFS (not S3, and a cluster to run); one object per event (millions of tiny objects, slow listing, high PUT cost).
- **Consequences:** JSONL is about 3× larger than Parquet. That is acceptable at 1.6 GB per day, and it is human-readable and crash-safe line by line. Late events land in their true hour, which is exactly what batch correction needs.

### TDR-6: Apache Superset for BI
- **Context:** The brief requires a dashboard with at least 5 charts, auto-refresh and no custom frontend.
- **Decision:** `apache/superset:4.0.2` with Postgres metadata. The dashboard is built by an idempotent REST bootstrap script kept in Git (`superset/bootstrap_dashboard.py`) and exported as a ZIP by `scripts/export_dashboard.sh`. Refresh is every 10 s.
- **Alternatives:** Grafana (good for time series, but the assignment names Superset); a hand-built web app (out of scope).
- **Consequences:** Superset is the heaviest single container (~1.5 GB). Its layout is desktop-first, so on a phone the charts stack and the tables scroll sideways.

### TDR-7: Docker Compose on one EC2 instance
- **Context:** AWS Academy Learner Lab, a ~$100 budget, one Ubuntu 24.04 t3.xlarge (16 GB).
- **Decision:** one Compose project, health checks and `depends_on` conditions, memory limits per service, named volumes for Kafka/Postgres/Superset, and bind mounts for checkpoints and spool. Only Superset is published publicly (still restricted by the security group).
- **Alternatives:** Kubernetes or EKS (cost and complexity); several EC2 instances (more credits, more networking).
- **Consequences:** a single point of failure, honestly labelled as educational. Reproducible with `scripts/bootstrap_ec2.sh` + `scripts/start.sh`.

### TDR-8: Dual writer with a disk spool
- **Context:** Kafka and S3 cannot be written atomically together, and the brief says no silent loss.
- **Decision:** S3 writes go through an on-disk spool first (durable). Kafka uses the idempotent producer, and anything still failing goes to a disk spool and is replayed in order. Retries are safe because every consumer is keyed by `event_id` (TDR-10). Partial writes are counted in metrics.
- **Alternatives:** the outbox pattern with a local database (heavier); writing only to Kafka and having Kafka Connect copy to S3 (that is Kappa-style ingestion, one more service, and it breaks the dual-write requirement); two-phase commit (not supported across Kafka and S3).
- **Consequences:** at-least-once delivery. A producer crash can lose the last half-written line (counted), and in-flight Kafka messages, which batch still counts from S3.

### TDR-9: Shared transformation code between the layers
- **Context:** Lambda's classic weakness is two implementations that disagree.
- **Decision:** `jobs/shared_transformations.py` holds `validated()`, which calls the producer's own Python validator through a Spark UDF, `parse_valid()`, which uses the explicit `EVENT_SCHEMA`, and `aggregate()`. Both jobs import them. Only dedupe differs, by design: watermark-bounded in the stream, exact in batch.
- **Alternatives:** separate SQL for batch and DataFrame code for the stream (drifts over time); a Python UDF for everything (slow).
- **Consequences:** a Python UDF costs some throughput (ample at 50 events/s, and an hour of data is about 180k rows). Parity is proven by `test_stream_and_batch_give_identical_results`, and contract parity by `test_spark_validation_matches_python`.

### TDR-10: Idempotent writes everywhere
- **Context:** Retries, replays and reruns must never change results.
- **Decision:** primary keys on the business grain. Speed uses `ON CONFLICT DO UPDATE` with full window values. Batch uses a range `DELETE`+`INSERT` in one transaction under an advisory lock, with no run columns in the table. Rejected events and metrics have content-derived keys. S3 retries reuse the same key.
- **Alternatives:** append-only output with "latest wins" queries (more complex reads and unbounded growth).
- **Consequences:** reruns are byte-identical (md5 checked in `scripts/test_batch_rerun.sh` and `tests/test_batch_idempotency.py`).

### TDR-11: Scheduler container instead of Airflow
- **Context:** One batch job on one schedule.
- **Decision:** `scheduler/scheduler.py`, a Python loop that runs `spark-submit` every `BATCH_INTERVAL_SECONDS` (default 3600; 300 for demos), plus `--once` for on-demand runs.
- **Alternatives:** Airflow (needs its own scheduler, webserver and metadata DB, about 2 GB of RAM, for one task); cron on the host (outside Compose, so harder to reproduce).
- **Consequences:** no DAG UI or retries-with-backoff. A failed run is recorded and the next run covers the gap, because each run starts at the previous boundary.
