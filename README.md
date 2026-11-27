# EventGuard

**Lambda-based real-time and historical crowd analytics for large venues.**
Built as a Data Engineering / Big Data college project. **All data is simulated.**

Operations teams at stadiums and festivals need two things: seconds-level visibility of gate flow, queues and parking so they can react, and accurate, corrected, auditable history for analysis. EventGuard gives both. A **speed layer** (Kafka → Spark Structured Streaming) provides low latency, and a **batch layer** (S3 → Spark batch) provides exact recomputation. A **serving layer** in PostgreSQL merges the two at a stored boundary, and Apache Superset shows the result.

## Why Lambda
Events arrive late, out of order and duplicated. A stream processor has to stop waiting at some point (its watermark), so it can only *estimate* recent minutes. Keeping an immutable raw copy in S3 lets a batch job recompute those minutes exactly, late events included. The merged view uses batch numbers wherever batch has run and live numbers after that. Kappa (stream only) would rely on Kafka's 7-day retention for every correction and would not meet the assignment's S3 batch requirement. See `docs/TECHNOLOGY_DECISIONS.md` (TDR-1).

## Architecture

```mermaid
flowchart LR
    SIM[Simulators: gates, food courts, parking<br/>+ CV adapter: Main Stage estimate] --> PRD[Producer<br/>validate + dual_writer + disk spool]
    PRD -->|every event| K[[Kafka KRaft<br/>eventguard-events<br/>3 partitions, 7 days]]
    PRD -->|every event, ~1 MB JSONL files| S3[(S3 raw/events/<br/>dt=YYYY-MM-DD/hr=HH/)]
    PRD -->|invalid + reason| DLQ[[eventguard-dlq]]
    K --> STR[Spark Structured Streaming<br/>2 min watermark, dedupe,<br/>1 min windows]
    DLQ --> STR
    S3 --> BAT[Spark batch<br/>hourly + on demand]
    STR -->|upsert| SA[(speed_aggregates)]
    BAT -->|replace range, 1 txn| BA[(batch_aggregates)]
    BAT --> MB[(merge_boundary)]
    SA & BA & MB --> V{{v_aggregates_merged<br/>batch ≤ boundary < speed}}
    V --> SUP[Superset 4.0.2<br/>10 charts, refresh 10 s]
```

More detail: `docs/ARCHITECTURE_DESIGN.md`, `docs/diagrams/*.mmd`.

## Tech stack (pinned)
| Layer | Technology | Version |
|---|---|---|
| Producer, simulators, CV adapter | Python, confluent-kafka, boto3 | 3.11.9, 2.4.0, 1.34.131 |
| Stream broker | Apache Kafka, KRaft (no ZooKeeper) | 3.7.1 |
| Speed + batch processing | Apache Spark (PySpark) on OpenJDK 17 | 3.5.1 |
| Raw store | Amazon S3 (SeaweedFS `3.68` S3-compatible server for offline development) | n/a |
| Serving | PostgreSQL | 15.7 |
| BI | Apache Superset | 4.0.2 |
| Deployment | Docker Compose on one Ubuntu 24.04 EC2 t3.xlarge | n/a |
| Tests | pytest | 8.2.2 |

## Event schema (summary)
One versioned JSON contract for every source (full spec: `docs/DATA_CONTRACT.md`):

`event_id` · `schema_version` (1) · `event_time` · `produced_at` · `venue_id` · `zone_id` · `device_id` · `source_type` (gate | food_court | parking | cv_camera) · `event_type` (entry | exit | queue_sample | order | vehicle_in | vehicle_out | occupancy_sample) · `count_delta` · `queue_length` · `wait_seconds` · `occupancy` · `is_synthetic`

Aggregates use 1-minute windows per `(venue_id, zone_id, source_type)` and hold `total_entries`, `total_exits`, `net_occupancy_change`, `avg_queue_length`, `avg_wait_seconds`, `max_occupancy` and `event_count`. Invalid events go to the `eventguard-dlq` topic and the `rejected_events` table with one of 11 reason codes.

## Configuration
Copy `.env.example` to `.env` (`scripts/start.sh` does this and fills in random secrets). `.env` is git-ignored. The main settings:

| Setting | Default | Meaning |
|---|---|---|
| `COMPOSE_PROFILES` | `cv` | add `local-s3` to use a local S3-compatible server (SeaweedFS) instead of AWS |
| `S3_BUCKET`, `AWS_REGION`, `S3_ENDPOINT_URL` | n/a | raw store; an empty endpoint means AWS |
| `AWS_ACCESS_KEY_ID` / `SECRET` / `SESSION_TOKEN` | empty | leave empty to use the EC2 LabInstanceProfile |
| `EVENTS_PER_SECOND` | 50 | producer rate |
| `DUPLICATE_RATE`, `LATE_EVENT_RATE`, `OUT_OF_ORDER_RATE`, `INVALID_RATE` | 0.02, 0.01, 0.05, 0.01 | injection rates |
| `MAX_LATENESS_SECONDS` | 600 | how old a "late" event can be |
| `WINDOW_DURATION`, `WATERMARK_DELAY` | 1 minute, 2 minutes | speed layer |
| `BATCH_INTERVAL_SECONDS`, `BATCH_ALIGN_MINUTES` | 3600, 60 | batch schedule (demo: 300, 5) |
| `BATCH_SAFETY_LAG_SECONDS`, `BATCH_LOOKBACK_MINUTES` | 300, 180 | batch range rule |
| `*_PASSWORD`, `SUPERSET_SECRET_KEY` | random | secrets |
| `*_HOST_PORT`, `SUPERSET_BIND` | 8088, 5432, … / 0.0.0.0 | host ports; everything except Superset binds to 127.0.0.1 |

## Launch
```bash
git clone <repo> EventGuard && cd EventGuard
bash scripts/bootstrap_ec2.sh      # fresh Ubuntu 24.04 only: Docker + Compose + swap (log out/in after)
scripts/start.sh                   # 1st run: writes .env -> set S3_BUCKET; 2nd run: builds and starts
scripts/smoke_test.sh              # end-to-end checks
scripts/status.sh                  # rates, lag, boundary, quality
```
Offline on a laptop: set `COMPOSE_PROFILES=local-s3,cv`, `S3_ENDPOINT_URL=http://local-s3:8333`, and set `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` to `LOCAL_S3_ACCESS_KEY` / `LOCAL_S3_SECRET_KEY`.

## Dashboard access
Superset listens on 8088. The security group allows it from your IP only. Through SSH:
```bash
ssh -i labsuser.pem -N -L 8088:localhost:8088 ubuntu@<EC2_PUBLIC_IP>
# open http://localhost:8088/superset/dashboard/eventguard/  (user admin, password SUPERSET_ADMIN_PASSWORD in .env)
```
Postgres (5432), the Spark UIs (4040 stream / 4041 batch) and Kafka (29092) are reached the same way. See `docs/RUNBOOK.md` §3.

## Testing duplicates and late events
```bash
scripts/inject_events.sh duplicates   # counts must not inflate
scripts/inject_events.sh late         # speed undercounts; batch corrects
scripts/inject_events.sh invalid      # -> eventguard-dlq -> rejected_events
```

## Triggering and verifying batch reconciliation
```bash
docker compose exec batch-scheduler python -m scheduler.scheduler --once     # run batch now
docker compose exec postgres psql -U eventguard -d eventguard -c \
  "SELECT * FROM v_batch_speed_correction WHERE event_count_correction <> 0 ORDER BY window_start DESC LIMIT 10;"
docker compose exec postgres psql -U eventguard -d eventguard -c "SELECT * FROM v_pipeline_status;"
scripts/test_batch_rerun.sh            # same range twice -> identical md5
```

## Running the tests
```bash
scripts/run_tests.sh                   # full suite in the Spark image, against Compose Postgres
scripts/run_tests.sh -k merge          # a subset
```
The suites cover the contract (every reason code, plus Python and Spark agreeing on every case), the producer (rate ≥ 50/s, injections, spool crash recovery, Kafka/S3 outage and replay), windows and metric formulas, stream and batch giving identical output, late-event correction, checkpoint restart, dedupe in both layers, merge boundary (overlap, gap, failed batch, contiguity, alignment), alerts, and batch rerun idempotency.

## Reproduce on a fresh EC2
Follow `docs/RUNBOOK.md` §9: Learner Lab, then a t3.xlarge Ubuntu 24.04 instance with 40 GB gp3, LabInstanceProfile and hop limit 2, security group 22 and 8088 from your IP only. Create the bucket, clone, `bootstrap_ec2.sh`, `start.sh` twice, then `smoke_test.sh`.

## Repository structure
```
EventGuard/
├── README.md  docker-compose.yml  .env.example  .gitignore  pytest.ini
├── docs/        PROJECT_OVERVIEW, ARCHITECTURE_DESIGN, DATA_CONTRACT, TECHNOLOGY_DECISIONS,
│                RUNBOOK, DEMO_PLAN, TRACEABILITY, REFLECTION, diagrams/*.mmd
├── producer/    producer.py config.py event_schema.py validation.py dual_writer.py spool.py jsonlog.py
│                simulators/{base,gate,food_court,parking}.py  tests/  Dockerfile requirements.txt
├── cv_adapter/  video_processor.py event_sender.py README.md requirements-yolo.txt
├── jobs/        stream_job.py batch_job.py shared_transformations.py shared_schema.py pg_writer.py
│                Dockerfile requirements.txt
├── scheduler/   scheduler.py
├── db/          init/{000_roles.sh,001_schema.sql,002_views.sql,003_metadata.sql}  migrations/
├── superset/    Dockerfile superset_config.py entrypoint.sh bootstrap_dashboard.py README.md export/
├── scripts/     start stop status smoke_test test_batch_rerun export_dashboard inject_events run_tests bootstrap_ec2 lib
├── data/        checkpoints/ spool/ sample/
└── tests/       conftest test_contract test_dedupe test_windows test_merge_boundary test_batch_idempotency
```

## Known limitations
A single Kafka broker with no HA. At-least-once delivery plus idempotent processing, not exactly-once end to end. Main Stage values are estimates. Alert thresholds are illustrative. Superset is desktop-first. Details: `docs/REFLECTION.md`.

## Team contributions
| Member | Contribution |
|---|---|
| _name_ | _e.g. data contract, producer, dual writer, tests_ |
| _name_ | _e.g. Spark stream/batch jobs, serving SQL_ |
| _name_ | _e.g. infrastructure, Superset, docs, demo_ |
