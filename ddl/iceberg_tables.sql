-- =============================================================================
-- Iceberg Lakehouse DDL — Nexlab Data Platform
-- =============================================================================
-- Creates tables in the Iceberg REST catalog (lakehouse) via Spark SQL.
-- This script is executed through Spark, not PostgreSQL.
--
-- Medallion Architecture:
--   Bronze  → Raw data, append-only, partitioned by month
--   Silver  → Cleansed, typed, deduplicated, star schema
--   Gold    → Business-ready aggregation marts
-- =============================================================================

-- ─── BRONZE LAYER ───────────────────────────────────────────────────────────

-- Raw trip data — append-only, one partition per month
CREATE TABLE IF NOT EXISTS lakehouse.bronze.yellow_trips (
    -- All columns from the raw Parquet (schema-on-read approach)
    -- We keep the original schema and add metadata columns
    vendor_id              INT,
    tpep_pickup_datetime   TIMESTAMP,
    tpep_dropoff_datetime  TIMESTAMP,
    passenger_count        INT,
    trip_distance          DOUBLE,
    ratecode_id            INT,
    store_and_fwd_flag     STRING,
    pickup_location_id     INT,
    dropoff_location_id    INT,
    payment_type           INT,
    fare_amount            DOUBLE,
    extra                  DOUBLE,
    mta_tax                DOUBLE,
    tip_amount             DOUBLE,
    tolls_amount           DOUBLE,
    improvement_surcharge  DOUBLE,
    total_amount           DOUBLE,
    congestion_surcharge   DOUBLE,
    airport_fee            DOUBLE,
    -- Metadata columns
    _source_file           STRING,
    _ingested_at           TIMESTAMP,
    cob_dt                 DATE
)
USING iceberg
PARTITIONED BY (MONTH(cob_dt))
TBLPROPERTIES (
    'format-version' = '2',
    'target-file-size-bytes' = '268435456'
);

-- Taxi zone lookup — small dimension table (265 rows)
CREATE TABLE IF NOT EXISTS lakehouse.bronze.taxi_zones (
    LocationID    INT,
    Borough       STRING,
    Zone          STRING,
    service_zone  STRING
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'target-file-size-bytes' = '134217728'
);

-- ─── SILVER LAYER ───────────────────────────────────────────────────────────

-- Dimension: taxi zones (SCD Type 1 — full refresh, small table)
CREATE TABLE IF NOT EXISTS lakehouse.silver.dim_zones (
    zone_id       INT,
    zone_name     STRING,
    borough       STRING,
    -- SCD metadata
    effective_from TIMESTAMP,
    effective_to   TIMESTAMP,
    is_current     BOOLEAN
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'target-file-size-bytes' = '134217728'
);

-- Fact: taxi trips (cleansed, typed, with surrogate key)
CREATE TABLE IF NOT EXISTS lakehouse.silver.fact_trips (
    trip_id                STRING,
    pickup_zone_id         INT,
    dropoff_zone_id        INT,
    pickup_datetime        TIMESTAMP,
    dropoff_datetime       TIMESTAMP,
    trip_duration_min      DOUBLE,
    trip_distance_miles    DOUBLE,
    passenger_count        INT,
    fare_amount            DOUBLE,
    total_amount           DOUBLE,
    payment_type           INT,
    tip_amount             DOUBLE,
    tolls_amount           DOUBLE,
    improvement_surcharge  DOUBLE,
    congestion_surcharge   DOUBLE,
    airport_fee            DOUBLE,
    cob_dt                 DATE
)
USING iceberg
PARTITIONED BY (cob_dt)
TBLPROPERTIES (
    'format-version' = '2',
    'target-file-size-bytes' = '268435456'
);

-- ─── GOLD LAYER ─────────────────────────────────────────────────────────────

-- Mart: daily revenue trends
CREATE TABLE IF NOT EXISTS lakehouse.gold.mart_daily_revenue (
    trip_date             DATE,
    total_trips           BIGINT,
    total_revenue         DOUBLE,
    avg_fare              DOUBLE,
    avg_tip               DOUBLE,
    avg_trip_distance     DOUBLE,
    avg_trip_duration_min DOUBLE,
    unique_pickup_zones   INT,
    cob_dt                DATE
)
USING iceberg
PARTITIONED BY (cob_dt)
TBLPROPERTIES (
    'format-version' = '2'
);

-- Mart: zone-level monthly performance
CREATE TABLE IF NOT EXISTS lakehouse.gold.mart_zone_stats (
    zone_id               INT,
    zone_name             STRING,
    borough               STRING,
    stat_month            STRING,
    total_pickups         BIGINT,
    total_revenue         DOUBLE,
    avg_fare              DOUBLE,
    unique_dropoff_zones  INT,
    cob_dt                DATE
)
USING iceberg
PARTITIONED BY (cob_dt)
TBLPROPERTIES (
    'format-version' = '2'
);

-- Mart: hourly demand patterns
CREATE TABLE IF NOT EXISTS lakehouse.gold.mart_hourly_patterns (
    trip_date             DATE,
    hour_of_day           INT,
    total_trips           BIGINT,
    avg_fare              DOUBLE,
    avg_passengers        DOUBLE,
    peak_zone_pickup      INT,
    cob_dt                DATE
)
USING iceberg
PARTITIONED BY (cob_dt)
TBLPROPERTIES (
    'format-version' = '2'
);
