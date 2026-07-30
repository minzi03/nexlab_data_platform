-- =============================================================================
-- PostgreSQL Init Script — runs on first container start
-- =============================================================================

-- Create ops schema for ETL metadata
CREATE SCHEMA IF NOT EXISTS ops;

-- ETL Flag Table
CREATE TABLE IF NOT EXISTS ops.flag_job_etl (
    id            BIGSERIAL PRIMARY KEY,
    job_name      TEXT NOT NULL,
    layer         TEXT NOT NULL,
    status        CHAR(1) NOT NULL CHECK (status IN ('R', 'S', 'F')),
    cob_dt        DATE NOT NULL,
    created_at    TIMESTAMP DEFAULT NOW(),
    UNIQUE (job_name, layer, cob_dt)
);

CREATE INDEX IF NOT EXISTS idx_flag_job_etl_lookup
    ON ops.flag_job_etl (job_name, layer, cob_dt, status);

-- Data Quality Results Table
CREATE TABLE IF NOT EXISTS ops.dq_check_result (
    id              BIGSERIAL PRIMARY KEY,
    check_name      TEXT NOT NULL,
    table_name      TEXT NOT NULL,
    check_type      TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('PASS', 'FAIL', 'WARN')),
    expected_value  TEXT,
    actual_value    TEXT,
    error_message   TEXT,
    cob_dt          DATE NOT NULL,
    run_timestamp   TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dq_check_cob_dt
    ON ops.dq_check_result (cob_dt, check_name);

-- Pipeline Runs Audit Table
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    id              BIGSERIAL PRIMARY KEY,
    dag_id          TEXT NOT NULL,
    run_id          TEXT,
    status          TEXT NOT NULL DEFAULT 'RUNNING',
    records_processed BIGINT DEFAULT 0,
    started_at      TIMESTAMP DEFAULT NOW(),
    completed_at    TIMESTAMP,
    duration_seconds FLOAT,
    error_message   TEXT
);
