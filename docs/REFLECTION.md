# EventGuard: Limitations & Reflection

## What the system does well
- **One contract, enforced everywhere.** The producer, the CV adapter, the stream job and the batch job all call the same Python validator, so a record cannot be valid in one layer and invalid in another. A test proves Python and Spark agree on every case.
- **The Lambda correction can be seen, not just claimed.** Events later than the 2-minute watermark are dropped by the speed layer (Spark's documented behaviour) and counted by the batch layer from S3. The *Batch vs speed correction* chart shows the difference minute by minute.
- **Reruns and replays are harmless.** Every write is keyed (upserts, a transactional range replace, content-derived ids), and a batch rerun produces a byte-identical table.
- **The merge is defined at window level** with a minute-aligned stored boundary, and automated tests cover overlap, gaps, a failed batch, contiguity and the "batch says zero" case.

## Known limitations (stated honestly)
| Area | Limitation | Why it is acceptable here / what would fix it |
|---|---|---|
| Delivery | At-least-once to each sink plus `event_id` dedupe, **not** exactly-once end to end. A producer crash can lose a half-written S3 line (counted) and in-flight Kafka messages (batch still counts them from S3). | Exactly-once across Kafka and S3 needs a transactional outbox or Kafka→S3 via Connect. That is out of scope for one host. |
| Speed dedupe | Bounded by the watermark. A duplicate arriving more than 2 minutes after the original is counted twice by the speed layer. | Batch dedupe is exact, so the next batch run corrects it. |
| Late-row filtering | With two stateful operators, Spark 3.5 filters late rows with the previous micro-batch's watermark, one trigger (10 s) later than you might expect. | Documented and tested. Batch corrects anything that slips through. |
| `late_beyond_watermark` metric | Approximated as Kafka timestamp − event_time > 120 s. Spark's own `numRowsDroppedByWatermark` is logged alongside it. | Good enough for monitoring, and documented. |
| Availability | Single Kafka broker (RF 1), single Postgres, single host. No HA. | Educational single-EC2 constraint. S3 holds every event, so analytics can be rebuilt. |
| Scale | Spark `local[2]` per job. Fine for 50 events/s; not for thousands. | Move to a Spark cluster or EMR; the code already uses DataFrame APIs. |
| Python UDF validation | Slower than native Spark expressions. | Chosen deliberately for exact parity. An hour of data (~180k rows) validates in seconds. |
| JSONL in S3 | About 3× larger than Parquet. | Simple and crash-safe. A compaction job could write Parquet for older partitions. |
| Batch reads | A run re-reads its lookback window (3 h by default) even if nothing changed. | Cheap at this volume. Production would track per-partition change markers. |
| Venue occupancy | Derived from the gate net flow and reset at 00:00 UTC. A missed gate reading would drift it, and every extra producer run on the same day (a restart, or `inject_events.sh`, each with its own simulated arrival wave) adds its entries to the running total, which can push it above 100%. | Real venues reconcile with periodic headcounts. For a clean demo, start from `scripts/stop.sh --wipe`. |
| CV adapter | Mock mode by default. YOLO counts are per-frame estimates in a fixed ROI, with no tracking and no unique counting. | It is an optional supporting source, by design. |
| Alerts | Thresholds are illustrative, not safety-certified, and recomputed for the last 6 hours on each run. | Real deployments need validated thresholds and notifications. |
| Dashboard | Superset is desktop-first; on a phone the charts stack and the tables scroll sideways. | Superset is the mandated BI tool. |
| Credentials | Learner Lab session keys expire (~4 h) unless LabInstanceProfile is used. | The spool absorbs the outage; refresh `.env` and restart the producer and batch. |

## What we would do next
1. Compact old S3 partitions to Parquet, and add a data-retention policy.
2. Add Kafka consumer-lag alerting and a "stale source" alert when a zone stops reporting.
3. Add CI (GitHub Actions) to run `pytest` and `docker compose config` on every push.
4. Replace the producer→S3 path with Kafka Connect's S3 sink, if the brief allowed it, to get one durable write instead of two.
5. Track speed-versus-batch correction per run, and alert when it exceeds a tolerance. A large correction means the speed layer, or one of the sinks, is losing data.

## Lessons learned
- Choosing the **merge boundary at window granularity** (and enforcing minute alignment in the database) made the "no overlap, no gap" property testable, instead of a matter of trust.
- Sharing transformation code is not enough on its own. **Order-independent arithmetic** (DECIMAL averages) was needed for the stream and batch results to be *identical* rather than merely close.
- Removing run-id and timestamp columns from `batch_aggregates` made "idempotent" literally checkable with an md5 checksum.
