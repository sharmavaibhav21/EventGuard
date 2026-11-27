# EventGuard: 15-minute Demo Script

**Before recording (T−20 min):** in `.env`, set the demo batch timing `BATCH_INTERVAL_SECONDS=300`, `BATCH_ALIGN_MINUTES=5`, `BATCH_SAFETY_LAG_SECONDS=120`, `BATCH_LOOKBACK_MINUTES=30`. Run `scripts/start.sh` and let it run for about 15 minutes so the dashboard has history and at least one batch run. Open the SSH tunnel, the dashboard and three terminals. Say early on, and repeat on screen: **all data is simulated**.

| Time | Show | Say / point at |
|---|---|---|
| 0:00–1:00 | Architecture diagram (README) | Problem: ops needs live numbers, analysts need exact history. Lambda: every event goes to Kafka (speed) and S3 (batch), and Postgres merges them at a boundary. Everything is simulated; the stage camera gives estimates. |
| 1:00–2:30 | `docker compose ps`, `scripts/status.sh` | One EC2, one Compose project, pinned versions. Only 8088 and 22 are open; Postgres, Kafka and Spark are on 127.0.0.1 behind the tunnel. |
| 2:30–3:30 | `docker compose logs --tail 3 producer` | `measured_eps` ≈ 50. Injection counters show duplicates, late, out-of-order and invalid events. |
| 3:30–4:30 | `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic eventguard-events` | 3 partitions, `retention.ms=604800000`. Capacity formula D = R × S × 604800 = 13.6 GB uncompressed (ARCHITECTURE §8). |
| 4:30–5:15 | `aws s3 ls --recursive s3://<bucket>/raw/events/ \| tail` | `dt=/hr=` partitions, ~1 MB JSONL objects, not one file per event. |
| 5:15–7:00 | Superset dashboard | Live occupancy, entries vs exits, food queue/wait, parking %, active alerts. The header states that the data is simulated. Auto-refresh 10 s. Superset reads only views, through a read-only role. |
| 7:00–8:30 | **Duplicates:** note one gate window's `event_count` (SQL below), then `scripts/inject_events.sh duplicates` | Rerun the SQL: the count grew only by the *new unique* events. `injected_duplicate` went up in `v_quality_summary`. Dedupe: `dropDuplicatesWithinWatermark` in the stream, `row_number` in batch. |
| 8:30–10:30 | **Late events and batch correction:** `scripts/inject_events.sh late`, then the *Batch vs speed correction* chart, then `docker compose exec batch-scheduler python -m scheduler.scheduler --once` | Events 2.5–10 min old fall behind the 2-minute watermark, so speed drops them (`late_beyond_watermark` metric). They are in S3, so batch counts them. After the run, the correction bars show the speed undercount that batch fixed, and the merged view now serves batch numbers for those windows. |
| 10:30–12:00 | **Restart recovery:** `docker compose kill stream-job`, wait 30 s, `docker compose up -d stream-job`, `docker compose logs -f stream-job` | Checkpoint holds offsets and state. It catches up, and the upserts make replays harmless. No gap in the live chart. |
| 12:00–13:30 | **Merge boundary:** *Pipeline status* chart, then the SQL below | Batch is authoritative up to the boundary and speed after it; every window appears once. Then `scripts/test_batch_rerun.sh`: same md5 twice, so batch is idempotent. |
| 13:30–14:15 | `scripts/inject_events.sh invalid`, then the *Rejected events by reason* chart | Validation reason codes, DLQ topic, nothing silently dropped. |
| 14:15–15:00 | Conclusions | What works; limits (single broker, no HA, at-least-once plus idempotency rather than exactly-once, CV values are estimates, thresholds are illustrative); next steps (REFLECTION.md). |

SQL used during the demo (`docker compose exec postgres psql -U eventguard -d eventguard`):

```sql
-- one window before/after duplicate injection
SELECT window_start, zone_id, event_count, layer FROM v_aggregates_merged
WHERE zone_id = 'GATE_A' ORDER BY window_start DESC LIMIT 3;

-- merge boundary: which layer serves which minutes, and no window twice
SELECT layer, min(window_start), max(window_end), count(*) FROM v_aggregates_merged GROUP BY layer;
SELECT count(*) - count(DISTINCT (window_start, venue_id, zone_id, source_type)) AS duplicates FROM v_aggregates_merged;
SELECT * FROM v_pipeline_status;
```
