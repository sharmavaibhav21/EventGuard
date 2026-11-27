-- EventGuard serving views. Superset reads ONLY these views (role bi_reader).

-- ===================================================================================
-- v_aggregates_merged: the Lambda serving view.
--   batch rows  for windows fully inside [coverage_start, boundary)
--   speed rows  for every other window (after the boundary, or before coverage began)
-- Both predicates are on whole 1-minute windows and the boundary is minute-aligned,
-- so a window comes from exactly one layer: no overlap, no gap, no double count.
-- With no successful batch yet (no merge_boundary row) everything comes from speed.
-- ===================================================================================
CREATE OR REPLACE VIEW v_aggregates_merged AS
SELECT b.window_start, b.window_end, b.venue_id, b.zone_id, b.source_type,
       b.total_entries, b.total_exits, b.net_occupancy_change,
       b.avg_queue_length, b.avg_wait_seconds, b.max_occupancy, b.event_count,
       'batch'::text AS layer
FROM batch_aggregates b
JOIN merge_boundary m ON m.id = 1
WHERE b.window_start >= m.coverage_start
  AND b.window_end   <= m.boundary
UNION ALL
SELECT s.window_start, s.window_end, s.venue_id, s.zone_id, s.source_type,
       s.total_entries, s.total_exits, s.net_occupancy_change,
       s.avg_queue_length, s.avg_wait_seconds, s.max_occupancy, s.event_count,
       'speed'::text AS layer
FROM speed_aggregates s
LEFT JOIN merge_boundary m ON m.id = 1
WHERE m.id IS NULL
   OR s.window_start >= m.boundary
   OR s.window_end   <= m.coverage_start;

-- ===================================================================================
-- v_zone_occupancy: occupancy over time per zone.
--   parking / cv_camera zones : max occupancy reported inside the window
--   VENUE_GATES               : running sum of (entries - exits) over all gates,
--                               restarting at 00:00 UTC each day
-- ===================================================================================
CREATE OR REPLACE VIEW v_zone_occupancy AS
WITH per_zone AS (
    SELECT window_start, window_end, venue_id, zone_id, source_type,
           max_occupancy::bigint AS occupancy, layer
    FROM v_aggregates_merged
    WHERE source_type IN ('parking', 'cv_camera') AND max_occupancy IS NOT NULL
),
gates AS (
    SELECT window_start, window_end, venue_id,
           SUM(net_occupancy_change) AS net,
           MIN(layer) AS layer
    FROM v_aggregates_merged
    WHERE source_type = 'gate'
    GROUP BY window_start, window_end, venue_id
),
venue AS (
    SELECT window_start, window_end, venue_id, 'VENUE_GATES'::text AS zone_id, 'gate'::text AS source_type,
           GREATEST(SUM(net) OVER (PARTITION BY venue_id, date_trunc('day', window_start AT TIME ZONE 'UTC')
                                   ORDER BY window_start), 0)::bigint AS occupancy,
           layer
    FROM gates
)
SELECT o.window_start, o.window_end, o.venue_id, o.zone_id, o.source_type, o.occupancy,
       z.capacity,
       CASE WHEN z.capacity IS NULL THEN NULL
            ELSE round(100.0 * o.occupancy / z.capacity, 1) END AS utilisation_pct,
       o.layer
FROM (SELECT * FROM per_zone UNION ALL SELECT * FROM venue) o
LEFT JOIN zone_capacity z ON z.zone_id = o.zone_id;

-- ===================================================================================
-- refresh_alerts(): rebuild derived alerts for the recent past from the merged view.
-- Called after every speed micro-batch and every batch run, so a batch correction
-- also corrects the alerts. Idempotent: delete + insert in one transaction.
-- ===================================================================================
CREATE OR REPLACE FUNCTION refresh_alerts(lookback interval DEFAULT interval '6 hours')
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    since timestamptz := date_trunc('minute', now() - lookback);
    n integer;
BEGIN
    PERFORM pg_advisory_xact_lock(4242);  -- stream and batch may call this at the same time
    DELETE FROM alerts WHERE window_start >= since;
    INSERT INTO alerts (window_start, window_end, venue_id, zone_id, rule_id,
                        observed_value, threshold_value, severity, message, layer)
    SELECT o.window_start, o.window_end, o.venue_id, o.zone_id,
           CASE WHEN o.source_type = 'parking' THEN 'PARKING_NEAR_FULL' ELSE 'OCCUPANCY_HIGH' END,
           o.occupancy, round(z.capacity * z.occupancy_alert_pct),
           CASE WHEN o.occupancy >= z.capacity THEN 'critical' ELSE 'warning' END,
           format('%s occupancy %s of %s (%s%%), threshold %s%%',
                  o.zone_id, o.occupancy, z.capacity, o.utilisation_pct,
                  round(z.occupancy_alert_pct * 100)),
           o.layer
    FROM v_zone_occupancy o
    JOIN zone_capacity z ON z.zone_id = o.zone_id
    WHERE o.window_start >= since
      AND z.capacity IS NOT NULL AND z.occupancy_alert_pct IS NOT NULL
      AND o.occupancy >= z.capacity * z.occupancy_alert_pct
    UNION ALL
    SELECT m.window_start, m.window_end, m.venue_id, m.zone_id, 'QUEUE_WAIT_HIGH',
           m.avg_wait_seconds, z.wait_alert_seconds,
           CASE WHEN m.avg_wait_seconds >= 2 * z.wait_alert_seconds THEN 'critical' ELSE 'warning' END,
           format('%s average wait %ss, threshold %ss', m.zone_id,
                  round(m.avg_wait_seconds::numeric), z.wait_alert_seconds),
           m.layer
    FROM v_aggregates_merged m
    JOIN zone_capacity z ON z.zone_id = m.zone_id
    WHERE m.window_start >= since
      AND z.wait_alert_seconds IS NOT NULL
      AND m.avg_wait_seconds >= z.wait_alert_seconds;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END $$;

-- Alerts from the last 15 minutes (what operations staff act on).
CREATE OR REPLACE VIEW v_live_alerts AS
SELECT window_start, zone_id, rule_id, severity, observed_value, threshold_value, message, layer
FROM alerts
WHERE window_start >= now() - interval '15 minutes'
ORDER BY window_start DESC, severity, zone_id;

-- Latest state per zone (last 5 minutes of merged data).
CREATE OR REPLACE VIEW v_zone_summary AS
WITH recent AS (
    SELECT * FROM v_aggregates_merged WHERE window_start >= now() - interval '5 minutes'
),
latest_occ AS (
    SELECT DISTINCT ON (zone_id) zone_id, occupancy, capacity, utilisation_pct
    FROM v_zone_occupancy
    WHERE window_start >= now() - interval '10 minutes'   -- no stale "current" values
    ORDER BY zone_id, window_start DESC
),
agg AS (
    SELECT zone_id, MIN(source_type) AS source_type, MAX(window_end) AS last_window_end,
           SUM(event_count) AS events_last_5m,
           SUM(total_entries) AS entries_last_5m, SUM(total_exits) AS exits_last_5m,
           round(AVG(avg_queue_length)::numeric, 1) AS avg_queue_length_5m,
           round(AVG(avg_wait_seconds)::numeric, 1) AS avg_wait_seconds_5m,
           string_agg(DISTINCT layer, '+') AS layers
    FROM recent GROUP BY zone_id
)
SELECT COALESCE(a.zone_id, o.zone_id) AS zone_id, a.source_type, a.last_window_end,
       a.events_last_5m, a.entries_last_5m, a.exits_last_5m,
       a.avg_queue_length_5m, a.avg_wait_seconds_5m,
       o.occupancy AS current_occupancy, o.capacity, o.utilisation_pct, a.layers
FROM agg a
FULL JOIN latest_occ o ON o.zone_id = a.zone_id;

-- ===================================================================================
-- v_batch_speed_correction: for every window the batch layer has covered, how much
-- the batch result differs from what the speed layer had computed. Positive
-- event_count_correction = events the speed layer missed (late beyond watermark,
-- or Kafka-side delays); negative = speed counted something batch did not see yet.
-- ===================================================================================
CREATE OR REPLACE VIEW v_batch_speed_correction AS
SELECT COALESCE(b.window_start, s.window_start) AS window_start,
       COALESCE(b.zone_id, s.zone_id)           AS zone_id,
       COALESCE(b.source_type, s.source_type)   AS source_type,
       COALESCE(b.event_count, 0)               AS batch_event_count,
       COALESCE(s.event_count, 0)               AS speed_event_count,
       COALESCE(b.event_count, 0) - COALESCE(s.event_count, 0)       AS event_count_correction,
       COALESCE(b.total_entries, 0) - COALESCE(s.total_entries, 0)   AS entries_correction,
       COALESCE(b.total_exits, 0) - COALESCE(s.total_exits, 0)       AS exits_correction
FROM batch_aggregates b
FULL JOIN speed_aggregates s
       ON s.window_start = b.window_start AND s.venue_id = b.venue_id
      AND s.zone_id = b.zone_id AND s.source_type = b.source_type
JOIN merge_boundary m ON m.id = 1
WHERE COALESCE(b.window_start, s.window_start) >= m.coverage_start
  AND COALESCE(b.window_end, s.window_end)     <= m.boundary;

-- Pipeline health in one row: merge boundary, last batch run, stream heartbeat.
CREATE OR REPLACE VIEW v_pipeline_status AS
SELECT m.coverage_start,
       m.boundary AS merge_boundary,
       round(EXTRACT(epoch FROM now() - m.boundary) / 60.0, 1) AS boundary_age_minutes,
       lb.run_id AS last_batch_run_id, lb.status AS last_batch_status,
       lb.finished_at AS last_batch_finished_at, lb.rows_out AS last_batch_rows_out,
       ls.status AS last_successful_batch_status, ls.finished_at AS last_successful_batch_at,
       st.status AS stream_status, st.last_heartbeat AS stream_heartbeat,
       (SELECT COUNT(*) FROM speed_aggregates s WHERE m.boundary IS NULL OR s.window_start >= m.boundary)
           AS speed_windows_after_boundary
FROM (SELECT 1) one
LEFT JOIN merge_boundary m ON m.id = 1
LEFT JOIN LATERAL (SELECT * FROM processing_runs WHERE job = 'batch_job'
                   ORDER BY started_at DESC LIMIT 1) lb ON true
LEFT JOIN LATERAL (SELECT * FROM processing_runs WHERE job = 'batch_job' AND status = 'SUCCESS'
                   ORDER BY started_at DESC LIMIT 1) ls ON true
LEFT JOIN LATERAL (SELECT * FROM processing_runs WHERE job = 'stream_job'
                   ORDER BY started_at DESC LIMIT 1) st ON true;

-- Data-quality counters. Producer counters are cumulative per producer run (summed over runs);
-- speed counters are per micro-batch (summed); batch shows only the latest successful run,
-- because batch runs re-read overlapping ranges.
CREATE OR REPLACE VIEW v_quality_summary AS
SELECT job, metric_name, SUM(metric_value) AS metric_value, MAX(recorded_at) AS last_recorded_at
FROM quality_metrics
WHERE job IN ('producer', 'speed', 'cv_adapter')
GROUP BY job, metric_name
UNION ALL
SELECT 'batch (latest run)', q.metric_name, q.metric_value, q.recorded_at
FROM quality_metrics q
WHERE q.job = 'batch'
  AND q.run_id = (SELECT run_id FROM processing_runs WHERE job = 'batch_job' AND status = 'SUCCESS'
                  ORDER BY started_at DESC LIMIT 1);

CREATE OR REPLACE VIEW v_rejected_by_reason AS
SELECT stage, reason_code, COUNT(*) AS rejected, MAX(rejected_at) AS last_seen
FROM rejected_events
GROUP BY stage, reason_code;
