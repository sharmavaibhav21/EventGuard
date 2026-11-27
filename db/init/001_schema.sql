-- EventGuard serving-layer tables (PostgreSQL 15).
-- Every write path is idempotent: primary keys + INSERT ... ON CONFLICT, or
-- delete-and-insert of a time range inside one transaction (batch layer).
-- All timestamps are timestamptz in UTC. ALL DATA IS SIMULATED.

-- ---------- reference data ----------
CREATE TABLE IF NOT EXISTS zone_capacity (
    zone_id              text PRIMARY KEY,
    venue_id             text NOT NULL,
    source_type          text NOT NULL,
    zone_name            text NOT NULL,
    capacity             integer CHECK (capacity > 0),          -- null = no occupancy rule
    occupancy_alert_pct  numeric(4,3) CHECK (occupancy_alert_pct > 0 AND occupancy_alert_pct <= 1),
    wait_alert_seconds   numeric(8,1) CHECK (wait_alert_seconds > 0)  -- null = no wait rule
);

-- ---------- speed layer (Spark Structured Streaming upserts) ----------
CREATE TABLE IF NOT EXISTS speed_aggregates (
    window_start          timestamptz NOT NULL,
    window_end            timestamptz NOT NULL,
    venue_id              text        NOT NULL,
    zone_id               text        NOT NULL,
    source_type           text        NOT NULL,
    total_entries         bigint      NOT NULL DEFAULT 0,
    total_exits           bigint      NOT NULL DEFAULT 0,
    net_occupancy_change  bigint      NOT NULL DEFAULT 0,
    avg_queue_length      double precision,
    avg_wait_seconds      double precision,
    max_occupancy         integer,
    event_count           bigint      NOT NULL,
    updated_at            timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, venue_id, zone_id, source_type),
    CHECK (window_end > window_start)
);
CREATE INDEX IF NOT EXISTS speed_aggregates_zone_time ON speed_aggregates (zone_id, window_start);
CREATE INDEX IF NOT EXISTS speed_aggregates_window_end ON speed_aggregates (window_end);

-- ---------- batch layer (Spark batch replaces whole time ranges) ----------
-- Deliberately no run-id / timestamp columns: re-running the batch job over the same
-- input must leave this table byte-for-byte identical (see scripts/test_batch_rerun.sh).
CREATE TABLE IF NOT EXISTS batch_aggregates (
    window_start          timestamptz NOT NULL,
    window_end            timestamptz NOT NULL,
    venue_id              text        NOT NULL,
    zone_id               text        NOT NULL,
    source_type           text        NOT NULL,
    total_entries         bigint      NOT NULL DEFAULT 0,
    total_exits           bigint      NOT NULL DEFAULT 0,
    net_occupancy_change  bigint      NOT NULL DEFAULT 0,
    avg_queue_length      double precision,
    avg_wait_seconds      double precision,
    max_occupancy         integer,
    event_count           bigint      NOT NULL,
    PRIMARY KEY (window_start, venue_id, zone_id, source_type),
    CHECK (window_end > window_start)
);
CREATE INDEX IF NOT EXISTS batch_aggregates_zone_time ON batch_aggregates (zone_id, window_start);
CREATE INDEX IF NOT EXISTS batch_aggregates_window_end ON batch_aggregates (window_end);

-- ---------- data quality ----------
CREATE TABLE IF NOT EXISTS rejected_events (
    rejection_id  text PRIMARY KEY,          -- dlq_id, or stream:<topic>:<partition>:<offset>, or batch:<sha256>
    stage         text NOT NULL CHECK (stage IN ('producer', 'stream_job', 'batch_job', 'cv_adapter')),
    reason_code   text NOT NULL,
    detail        text,
    event_id      text,
    raw_payload   text,
    rejected_at   timestamptz NOT NULL,
    recorded_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS rejected_events_reason ON rejected_events (reason_code, rejected_at);

CREATE TABLE IF NOT EXISTS quality_metrics (
    job           text NOT NULL,             -- producer | speed | batch | cv_adapter
    run_id        text NOT NULL,             -- producer run, speed micro-batch offsets, batch run id
    metric_name   text NOT NULL,             -- valid, invalid, duplicates, late_beyond_watermark, ...
    metric_value  bigint NOT NULL,
    period_start  timestamptz,
    period_end    timestamptz,
    recorded_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job, run_id, metric_name)
);
CREATE INDEX IF NOT EXISTS quality_metrics_recorded ON quality_metrics (job, recorded_at);

-- ---------- operational metadata ----------
CREATE TABLE IF NOT EXISTS processing_runs (
    run_id          text PRIMARY KEY,
    job             text NOT NULL CHECK (job IN ('batch_job', 'stream_job')),
    job_version     text NOT NULL,
    status          text NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED', 'STOPPED')),
    started_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    last_heartbeat  timestamptz,
    covered_start   timestamptz,
    covered_end     timestamptz,
    rows_in         bigint,
    rows_valid      bigint,
    rows_invalid    bigint,
    rows_duplicate  bigint,
    rows_out        bigint,
    error           text,
    details         jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS processing_runs_job_time ON processing_runs (job, started_at DESC);

-- One row. Batch is authoritative for windows inside [coverage_start, boundary);
-- speed is used everywhere else. Only a successful, contiguous batch run moves it.
CREATE TABLE IF NOT EXISTS merge_boundary (
    id              integer PRIMARY KEY CHECK (id = 1),
    coverage_start  timestamptz NOT NULL,
    boundary        timestamptz NOT NULL,
    last_run_id     text NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    CHECK (boundary > coverage_start),
    -- minute-aligned so a 1-minute window is never split across the two layers
    CHECK (date_trunc('minute', boundary) = boundary),
    CHECK (date_trunc('minute', coverage_start) = coverage_start)
);

-- ---------- derived alerts (illustrative thresholds, not safety-certified) ----------
CREATE TABLE IF NOT EXISTS alerts (
    window_start     timestamptz NOT NULL,
    window_end       timestamptz NOT NULL,
    venue_id         text NOT NULL,
    zone_id          text NOT NULL,
    rule_id          text NOT NULL CHECK (rule_id IN ('OCCUPANCY_HIGH', 'PARKING_NEAR_FULL', 'QUEUE_WAIT_HIGH')),
    observed_value   double precision NOT NULL,
    threshold_value  double precision NOT NULL,
    severity         text NOT NULL CHECK (severity IN ('warning', 'critical')),
    message          text NOT NULL,
    layer            text NOT NULL,
    computed_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, zone_id, rule_id)
);
CREATE INDEX IF NOT EXISTS alerts_time ON alerts (window_start DESC);
