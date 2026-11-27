# Requirements Traceability

Each requirement from the brief, mapped to the code that implements it, the automated test that checks it, and what to show as evidence. Rubric weights: Design 17 · Technology decisions 8 · Infrastructure 20 · Data processing 30 · Serving/BI 15 · Docs/demo/reflection 10.

| # | Requirement | Implementation | Automated check | Demo / evidence |
|---|---|---|---|---|
| 1 | Lambda (not Kappa): every event to S3 **and** Kafka | `producer/dual_writer.py` | `producer/tests/test_dual_writer.py::test_happy_path_every_event_in_both_sinks` | `smoke_test.sh` §2–4 |
| 2 | Configurable rate, default ≥ 50 events/s | `producer/producer.py` `Producer.run`, `EVENTS_PER_SECOND` | `test_producer.py::test_rate_reaches_50_events_per_second` | `measured_eps` in producer log; `smoke_test.sh` §3 |
| 3 | Inject duplicates / late / out-of-order / invalid | `EventFactory.next`, `corrupt()`, `scripts/inject_events.sh` | `test_producer.py::test_injections_are_flagged_and_routed` | DEMO 7:00–10:30 |
| 4 | Explicit, versioned contract; validation; reason codes | `producer/event_schema.py`, `validation.py` | `tests/test_contract.py` (all 11 codes) | `v_rejected_by_reason` chart |
| 5 | Explicit schemas in Spark and SQL (no inference) | `jobs/shared_schema.py` `EVENT_SCHEMA`, `DLQ_SCHEMA`; `db/init/001_schema.sql` | `test_spark_validation_matches_python` | code review |
| 6 | Dead-letter path (Kafka topic + Postgres table) | producer → `eventguard-dlq`; `stream_job.quality_rows` → `rejected_events` | `test_injections_are_flagged_and_routed`, `test_rerun_is_identical` (batch rejects) | `smoke_test.sh` §7 |
| 7 | Spool + replay with no loss when Kafka or S3 is down | `producer/spool.py`, `DualWriter.replay_kafka_spool`, `upload_ready` | `test_kafka_down_then_recovers_no_loss`, `test_s3_down_then_recovers_no_loss_same_key`, `test_recover_seals_open_files_and_drops_only_torn_line` | RUNBOOK §8 |
| 8 | S3 date/hour partitions, reasonable file sizes | `S3Spool` (event-time `dt=/hr=`, 60 s / 5,000 events) | `test_partitions_by_event_time_hour`, `test_rotates_by_age_and_by_size` | `smoke_test.sh` §4 (layout + average size) |
| 9 | Kafka KRaft, 3 partitions, retention.ms=604800000 | `docker-compose.yml` `kafka`, `kafka-init` | n/a | `smoke_test.sh` §2 |
| 10 | Shared transformation code, unit-tested for parity | `jobs/shared_transformations.py` | `test_windows.py::test_stream_and_batch_give_identical_results` | n/a |
| 11 | Dedupe (stream: dropDuplicatesWithinWatermark; batch: row_number) | `dedupe_stream`, `dedupe_batch` | `tests/test_dedupe.py` (3 tests) | DEMO 7:00 |
| 12 | 1-minute tumbling event-time windows per zone/source | `aggregate()` | `test_tumbling_window_boundaries`, `test_metric_formulas` | n/a |
| 13 | Watermark 2 min (configurable); late-event policy and correction | `dedupe_stream`, `WATERMARK_DELAY`; ARCHITECTURE §4 | `test_late_event_dropped_by_speed_counted_by_batch`, `test_out_of_order_within_watermark_is_counted_by_speed`, `test_batch_correction_of_late_events` | DEMO 8:30 (correction chart) |
| 14 | Checkpointing and restart recovery | `stream_job.py` checkpointLocation, `restart: unless-stopped` | `test_stream_restart_resumes_from_checkpoint` | DEMO 10:30 |
| 15 | Batch idempotency (rerun = identical tables) | `pg_writer.replace_batch_range` | `test_batch_idempotency.py::test_rerun_is_identical` | `scripts/test_batch_rerun.sh` |
| 16 | Merge boundary: no gap / overlap / double count; failed batch | `v_aggregates_merged`, `merge_boundary`, contiguity rule | `tests/test_merge_boundary.py` (12 tests) | `smoke_test.sh` §6; DEMO 12:00 |
| 17 | Scheduled + on-demand batch | `scheduler/scheduler.py` | `test_scheduled_mode_moves_boundary_without_gaps`, `test_compute_range_rules` | RUNBOOK §4 |
| 18 | Serving design: indexes, merged views, ON CONFLICT upserts | `001_schema.sql`, `002_views.sql`, `pg_writer.py` | `test_speed_upsert_is_idempotent` | n/a |
| 19 | Operational metadata: processing_runs, merge_boundary | `pg_writer.run_*`, `replace_batch_range` | `test_rerun_is_identical` (runs) | `v_pipeline_status` chart |
| 20 | Quality metrics per run | `quality_metrics` from producer, speed, batch, CV | `test_rerun_is_identical` | *Data quality counters* chart |
| 21 | Alerts (occupancy ≥ 90%, wait threshold, parking ≥ 95%) | `refresh_alerts()`, `zone_capacity` | `test_alerts_from_merged_view` | *Active alerts* chart |
| 22 | Observability: structured logs, lag/throughput, status/smoke scripts | `producer/jsonlog.py`, `stream_progress` log, `scripts/status.sh`, `smoke_test.sh` | n/a | DEMO 1:00 |
| 23 | Capacity plan D = R × S × 604800, S3 and Postgres sizes | ARCHITECTURE §8 | n/a | doc |
| 24 | Schema evolution plan | DATA_CONTRACT §5 | n/a | doc |
| 25 | Superset reads only merged views; ≥ 5 charts; auto-refresh; correction chart; export | `superset/bootstrap_dashboard.py` (10 charts, refresh 10 s), `bi_reader` role, `scripts/export_dashboard.sh` | `smoke_test.sh` §8–9 | dashboard screenshots |
| 26 | One EC2, Docker Compose, pinned versions, health checks | `docker-compose.yml`, Dockerfiles | `docker compose config` | RUNBOOK §9 |
| 27 | Only 8088 + 22 exposed; the rest via SSH tunnel | 127.0.0.1 port bindings; security group in RUNBOOK §9 | `smoke_test.sh` §8 (BI role) | `docker compose ps` ports |
| 28 | No secrets in Git, `.env.example` only | `.gitignore`, `start.sh` random secrets | n/a | `git ls-files` |
| 29 | All data labelled SIMULATED | `is_synthetic`, dashboard header, docs | n/a | dashboard header |
| 30 | CV adapter through the same contract (optional) | `cv_adapter/` (mock + YOLO) | n/a (mock run in Compose) | live occupancy chart, STAGE_MAIN |
| 31 | Docs, demo ≤ 15 min, fresh-EC2 guide, reflection | `docs/*`, README | n/a | DEMO_PLAN |
