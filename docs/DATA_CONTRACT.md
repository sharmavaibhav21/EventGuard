# EventGuard: Data Contract (schema_version 1)

One JSON event schema serves every source. The source of truth is `producer/event_schema.py` and `producer/validation.py`. The producer, the CV adapter, the Spark stream job and the Spark batch job all call **the same** validator, so every layer rejects exactly the same records with the same reason codes (`tests/test_contract.py::test_spark_validation_matches_python`). **All events are simulated** (`is_synthetic: true`).

## 1. Fields

| Field | Type | Required | Constraints | Example |
|---|---|---|---|---|
| `event_id` | string | yes | ≤128 chars of `[A-Za-z0-9_.:-]`; unique per real event; a re-sent copy keeps its id | `"592b2c13-4b4a-4861-8eca-41615560bdeb"` |
| `schema_version` | integer | yes | must be in {1} | `1` |
| `event_time` | string | yes | UTC, exactly `YYYY-MM-DDTHH:MM:SS.mmmZ`; at most 300 s after `produced_at` | `"2026-11-27T10:15:30.123Z"` |
| `produced_at` | string | yes | same format; when the source emitted the event (used as ingestion time) | `"2026-11-27T10:15:31.000Z"` |
| `venue_id` | string | yes | ≤128 chars of `[A-Za-z0-9_.:-]` | `"VENUE_01"` |
| `zone_id` | string | yes | one of `GATE_A, GATE_B, FOOD_1, FOOD_2, PARK_N, PARK_S, STAGE_MAIN` | `"GATE_A"` |
| `device_id` | string | yes | ≤128 chars of `[A-Za-z0-9_.:-]` | `"GATE_A_TURNSTILE_2"` |
| `source_type` | enum | yes | `gate \| food_court \| parking \| cv_camera`; must match the zone | `"gate"` |
| `event_type` | enum | yes | `entry \| exit \| queue_sample \| order \| vehicle_in \| vehicle_out \| occupancy_sample`; must be allowed for the source | `"entry"` |
| `count_delta` | int or null | per type | 0..500; people / vehicles / orders in this reading | `12` |
| `queue_length` | int or null | per type | 0..2000 people waiting | `34` |
| `wait_seconds` | number or null | per type | 0..7200 seconds, estimated | `850.5` |
| `occupancy` | int or null | per type | 0..100000 people or vehicles present | `120` |
| `is_synthetic` | boolean | yes | `true` for every EventGuard source | `true` |

Unknown extra fields are ignored. That is what lets the schema evolve compatibly (section 5).

### Allowed combinations (zone → source → event types → required metric)

| Zone(s) | source_type | event_type | Must set | Must be null |
|---|---|---|---|---|
| GATE_A, GATE_B | gate | entry, exit | count_delta | queue_length, wait_seconds, occupancy |
| FOOD_1, FOOD_2 | food_court | queue_sample | queue_length, wait_seconds | count_delta, occupancy |
| FOOD_1, FOOD_2 | food_court | order | count_delta (orders) | the other three |
| PARK_N, PARK_S | parking | vehicle_in, vehicle_out | count_delta (vehicles) | the other three |
| PARK_N, PARK_S | parking | occupancy_sample | occupancy (vehicles parked) | the other three |
| STAGE_MAIN | cv_camera | occupancy_sample | occupancy (people **estimated**) | the other three |

Requiring the unused metrics to be null keeps aggregates honest: nothing ever sums a queue length with a turnstile count.

## 2. Examples per source

```json
{"event_id":"8c0d...","schema_version":1,"event_time":"2026-11-27T10:15:30.123Z","produced_at":"2026-11-27T10:15:30.123Z",
 "venue_id":"VENUE_01","zone_id":"GATE_A","device_id":"GATE_A_TURNSTILE_2","source_type":"gate","event_type":"entry",
 "count_delta":3,"queue_length":null,"wait_seconds":null,"occupancy":null,"is_synthetic":true}

{"event_id":"1f2e...","schema_version":1,"event_time":"2026-11-27T10:15:31.000Z","produced_at":"2026-11-27T10:15:31.000Z",
 "venue_id":"VENUE_01","zone_id":"FOOD_1","device_id":"FOOD_1_QCAM","source_type":"food_court","event_type":"queue_sample",
 "count_delta":null,"queue_length":34,"wait_seconds":850.5,"occupancy":null,"is_synthetic":true}

{"event_id":"592b...","schema_version":1,"event_time":"2026-11-27T10:15:32.500Z","produced_at":"2026-11-27T10:15:32.500Z",
 "venue_id":"VENUE_01","zone_id":"PARK_N","device_id":"PARK_N_BARRIER_IN","source_type":"parking","event_type":"vehicle_in",
 "count_delta":2,"queue_length":null,"wait_seconds":null,"occupancy":null,"is_synthetic":true}

{"event_id":"a7b1...","schema_version":1,"event_time":"2026-11-27T10:15:35.000Z","produced_at":"2026-11-27T10:15:35.010Z",
 "venue_id":"VENUE_01","zone_id":"STAGE_MAIN","device_id":"STAGE_CAM_01","source_type":"cv_camera","event_type":"occupancy_sample",
 "count_delta":null,"queue_length":null,"wait_seconds":null,"occupancy":83,"is_synthetic":true}
```

The Main Stage value is a per-frame estimate of the people visible inside a fixed region of interest. It is **not** a unique-person count, and nobody is tracked or identified.

## 3. Validation rules and dead-letter reason codes

Checks run in this order, and the first failure wins:

| Code | Meaning |
|---|---|
| `MALFORMED_JSON` | Not parseable, or not a JSON object |
| `MISSING_FIELD` | A required field is absent or null, or a metric required by the event type is null |
| `BAD_TYPE` | Wrong JSON type (e.g. `"12"` for a count, `1.5` for an int, `"true"` for a boolean), or an id with illegal characters (a trailing newline included) |
| `UNSUPPORTED_SCHEMA_VERSION` | `schema_version` not in {1} |
| `BAD_TIMESTAMP` | Not `YYYY-MM-DDTHH:MM:SS.mmmZ`, or not a real date (e.g. Feb 30) |
| `FUTURE_TIMESTAMP` | `event_time` more than 300 s after `produced_at`, **or**, where the pipeline knows when it received the record (the producer's clock, the Kafka record timestamp in the stream job), more than 300 s after that. The second check stops a source with a wrong clock from pushing the stream watermark into the future. The batch layer applies only the first check, so a rerun next week gives the same answer |
| `UNKNOWN_ZONE` | `zone_id` is not one of the seven zones |
| `BAD_ENUM` | `source_type` or `event_type` is not in its enum |
| `INCOMPATIBLE_TYPE` | Zone/source mismatch, event type not allowed for the source, or a metric set that must be null |
| `NEGATIVE_VALUE` | Required metric < 0 |
| `OUT_OF_RANGE` | Required metric above its maximum |

**Dead-letter record** (Kafka topic `eventguard-dlq`, stored in `rejected_events`):

```json
{"dlq_id":"uuid","stage":"producer","reason_code":"NEGATIVE_VALUE","detail":"count_delta=-5 is negative",
 "event_id":"8c0d... or null","raw_payload":"<original text>","rejected_at":"2026-11-27T10:15:30.123Z"}
```

The stream and batch jobs re-validate everything they read. Anything they reject is stored with `stage = stream_job` (id `stream:<topic>:<partition>:<offset>`) or `stage = batch_job` (id `batch:<sha256 of the raw line>`). Nothing is silently dropped: every rejection is either a row in `rejected_events` or a counter in `quality_metrics` (`dlq_unreadable`).

## 4. Duplicates and late data

- **Duplicates** keep their `event_id`. The speed layer removes them with `dropDuplicatesWithinWatermark(event_id)` (2-minute watermark). The batch layer keeps exactly one row per `event_id` with `row_number()`, ordered by `produced_at`, with the raw text as a deterministic tie-break.
- **Out-of-order** (≤ 2 minutes behind the watermark): counted by both layers.
- **Late** (older than the watermark): dropped by the speed layer, counted by the batch layer from S3. See ARCHITECTURE_DESIGN.md §4.

## 5. Schema evolution policy

- `schema_version` is an integer, and consumers accept the versions listed in `SUPPORTED_SCHEMA_VERSIONS`.
- **Backward-compatible change (stays v1):** adding a new *optional* field. Old consumers ignore unknown fields: the validator ignores them, and Spark's `from_json` with an explicit schema drops them. New consumers treat the field as null when it is missing. Raw S3 files never change, so old files still parse.
- **Breaking change (new version):** renaming or removing a field, changing a type or unit, or changing a metric's meaning. Steps:
  1. Add `2` to `SUPPORTED_SCHEMA_VERSIONS` and teach the validator the v2 rules, keeping v1 unchanged.
  2. Add a v2 Spark schema and normalise v2 to the internal columns inside `shared_transformations.parse_valid()`.
  3. Deploy the consumers first, then the producers.
  4. The batch layer can still recompute old ranges, because v1 files remain valid.
  5. Add any new Postgres columns through a numbered script in `db/migrations/`.
- Enum additions (a new zone, source or event type) are a contract change. Update `event_schema.py`, `zone_capacity` and the docs together.

## 6. Output tables

**Grain:** `(window_start, window_end, venue_id, zone_id, source_type)`, using 1-minute tumbling windows on `event_time` (UTC). **Primary key:** `(window_start, venue_id, zone_id, source_type)`; `window_end` is always `window_start + 1 minute`.

| Metric | Exact formula (over valid, de-duplicated events in the window) |
|---|---|
| `total_entries` | `SUM(count_delta)` where `event_type IN ('entry','vehicle_in')`, 0 if none |
| `total_exits` | `SUM(count_delta)` where `event_type IN ('exit','vehicle_out')`, 0 if none |
| `net_occupancy_change` | `total_entries − total_exits` |
| `avg_queue_length` | `ROUND(AVG(queue_length), 3)` over `queue_sample` events, null if none |
| `avg_wait_seconds` | `ROUND(AVG(CAST(wait_seconds AS DECIMAL(12,3))), 3)` over `queue_sample`, null if none. DECIMAL makes the result independent of row order, so stream and batch match exactly |
| `max_occupancy` | `MAX(occupancy)` over `occupancy_sample` events, null if none |
| `event_count` | `COUNT(*)` of all valid, de-duplicated events in the window (orders included) |

Point estimates (queue, occupancy) are averaged or maxed, never summed. Interval counts are summed, which is valid because each event is a disjoint sensor reading.

| Table / view | Grain / key | Written by |
|---|---|---|
| `speed_aggregates` | PK above, plus `updated_at` | stream job (upsert) |
| `batch_aggregates` | PK above, no run columns (rerun-identical) | batch job (replace range) |
| `merge_boundary` | single row `id = 1`: `coverage_start`, `boundary`, `last_run_id` | batch job |
| `processing_runs` | `run_id`: job, version, status, covered range, row counts, error, details JSON | both jobs |
| `quality_metrics` | `(job, run_id, metric_name)` → value, period | producer, CV adapter, stream, batch |
| `rejected_events` | `rejection_id` | stream job (DLQ + its own rejects), batch job |
| `zone_capacity` | `zone_id`: capacity, alert % and wait thresholds (illustrative) | seed SQL |
| `alerts` | `(window_start, zone_id, rule_id)` | `refresh_alerts()` |
| `v_aggregates_merged` | aggregate grain plus `layer` (`batch` / `speed`) | view |
| `v_zone_occupancy` | window × zone: occupancy, capacity, utilisation %. `VENUE_GATES` = running sum of gate net flow per UTC day | view |
| `v_live_alerts`, `v_zone_summary`, `v_batch_speed_correction`, `v_pipeline_status`, `v_quality_summary`, `v_rejected_by_reason` | see `db/init/002_views.sql` | views |

**Alert rules** (computed from the merged view, so a batch correction also corrects the alerts):

| rule_id | Condition | Severity |
|---|---|---|
| `OCCUPANCY_HIGH` | stage or venue occupancy ≥ 90% of capacity | critical if ≥ 100% |
| `PARKING_NEAR_FULL` | parking occupancy ≥ 95% of capacity | critical if ≥ 100% |
| `QUEUE_WAIT_HIGH` | food-court average wait ≥ 600 s | critical if ≥ 1200 s |
