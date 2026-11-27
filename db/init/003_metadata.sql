-- Reference data and read-only grants.
-- Capacities and thresholds are illustrative project values, not safety-certified limits.
-- PARK_N / PARK_S capacities must match producer/simulators/parking.py (LOT_CAPACITY).

INSERT INTO zone_capacity (zone_id, venue_id, source_type, zone_name, capacity, occupancy_alert_pct, wait_alert_seconds) VALUES
    ('GATE_A',      'VENUE_01', 'gate',       'Main Gate A',          NULL,  NULL,  NULL),
    ('GATE_B',      'VENUE_01', 'gate',       'Main Gate B',          NULL,  NULL,  NULL),
    ('VENUE_GATES', 'VENUE_01', 'gate',       'Venue (via gates)',    30000, 0.900, NULL),
    ('FOOD_1',      'VENUE_01', 'food_court', 'Food Court 1',         NULL,  NULL,  600),
    ('FOOD_2',      'VENUE_01', 'food_court', 'Food Court 2',         NULL,  NULL,  600),
    ('PARK_N',      'VENUE_01', 'parking',    'Parking North',        2000,  0.950, NULL),
    ('PARK_S',      'VENUE_01', 'parking',    'Parking South',        1500,  0.950, NULL),
    ('STAGE_MAIN',  'VENUE_01', 'cv_camera',  'Main Stage (CV est.)', 1000,  0.900, NULL)
ON CONFLICT (zone_id) DO UPDATE SET
    venue_id = EXCLUDED.venue_id, source_type = EXCLUDED.source_type, zone_name = EXCLUDED.zone_name,
    capacity = EXCLUDED.capacity, occupancy_alert_pct = EXCLUDED.occupancy_alert_pct,
    wait_alert_seconds = EXCLUDED.wait_alert_seconds;

-- Superset's connection role may read the serving views and nothing else.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader') THEN
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO bi_reader', current_schema());
        GRANT SELECT ON v_aggregates_merged, v_zone_occupancy, v_live_alerts, v_zone_summary,
                        v_batch_speed_correction, v_pipeline_status, v_quality_summary,
                        v_rejected_by_reason
            TO bi_reader;
    END IF;
END $$;
