# NYC TLC Trip Data Lakehouse — Design Document

**Author:** Nguyen Minh Duy
**Date:** July 2026
**Purpose:** Nexlab Data Engineer Entrance Test

---

## 1. Problem Statement

NYC taxi operators and city planners need to analyze trip patterns, revenue trends, and zone-level performance across millions of taxi trips. Raw trip data is published monthly as Parquet files by the NYC Taxi and Limousine Commission, but:

- Data spans 12 months with ~180M records across multiple files
- No pre-built analytics layer for business consumption
- No automated quality checks or freshness monitoring
- Manual analysis requires downloading and joining multiple datasets

**Goal:** Build an automated, scalable data platform that ingests, transforms, and serves NYC TLC trip data for analytical consumption.

---

## 2. Architecture Overview

```
┌──────────────────────────────────────────────────────────┐
│                    SERVING LAYER                         │
│              Streamlit Dashboard (Port 8501)             │
│         Queries via Trino → Iceberg REST Catalog        │
├──────────────────────────────────────────────────────────┤
│                   ORCHESTRATION                          │
│           Apache Airflow 2.10 (LocalExecutor)           │
│              DAG: nyctlc_pipeline_dag                    │
├──────────────────────────────────────────────────────────┤
│              DISTRIBUTED PROCESSING                      │
│        Apache Spark 3.5 (1 Master + 1 Worker)           │
│        PySpark transformations + Iceberg writes         │
├──────────────────────────────────────────────────────────┤
│                   QUERY ENGINE                           │
│              Trino 435 (OLAP queries)                   │
│         Reads directly from Iceberg REST catalog        │
├──────────────────────────────────────────────────────────┤
│                 LAKEHOUSE STORAGE                        │
│       MinIO (S3) + Iceberg REST Catalog                 │
│     Bronze → Silver → Gold (Medallion Architecture)     │
├──────────────────────────────────────────────────────────┤
│                  METADATA STORE                          │
│              PostgreSQL 15 (ops schema)                 │
│        ETL flags, DQ results, pipeline audit            │
└──────────────────────────────────────────────────────────┘
```

---

## 3. Tech Stack Justification

| Component | Choice | Why |
|---|---|---|
| **Distributed Engine** | Apache Spark 3.5 | Industry-standard for large-scale data processing; native Iceberg support; PySpark API for rapid development |
| **Lakehouse Format** | Apache Iceberg 1.4.3 | Open format, schema evolution, time travel, REST catalog support, hidden partitioning |
| **Object Storage** | MinIO | S3-compatible, lightweight, runs locally; no cloud cost |
| **Query Engine** | Trino 435 | Fast OLAP queries directly on Iceberg; no data movement needed |
| **Orchestration** | Airflow 2.10 | Mature ecosystem, Python-native, SparkSubmitOperator, sensor-based cross-DAG dependencies |
| **Serving Layer** | Streamlit | Rapid prototyping, Python-native, interactive charts, easy deployment |
| **Metadata Store** | PostgreSQL 15 | Battle-tested, lightweight, supports ops metadata (flags, DQ results, audit) |

---

## 4. Data Model

### 4.1 Bronze Layer (Raw)

| Table | Records | Description |
|---|---|---|
| `bronze.yellow_trips` | ~180M rows | Raw trip data, append-only, partitioned by month |
| `bronze.taxi_zones` | 265 rows | Taxi zone lookup (LocationID, Borough, Zone) |

### 4.2 Silver Layer (Cleansed)

| Table | Grain | Description |
|---|---|---|
| `silver.fact_trips` | 1 row = 1 trip | Cleansed trips with surrogate key, calculated duration, filtered for quality |
| `silver.dim_zones` | 1 row = 1 zone | Zone dimension with SCD Type 1 metadata |

**Star Schema:**
```
dim_zones (zone_id PK)
    ↑
fact_trips (trip_id PK, pickup_zone_id FK, dropoff_zone_id FK)
```

### 4.3 Gold Layer (Business Marts)

| Table | Grain | Business Question |
|---|---|---|
| `gold.mart_daily_revenue` | 1 row/day | What are the daily revenue trends? |
| `gold.mart_zone_stats` | 1 row/zone/month | Which zones generate the most revenue? |
| `gold.mart_hourly_patterns` | 1 row/hour/day | What are the peak demand hours? |

---

## 5. Pipeline Design

### 5.1 DAG Structure

```
nyctlc_pipeline_dag
│
├── bronze/
│   └── ingest_trips (Spark JDBC/Parquet → Iceberg)
│
├── silver/
│   ├── transform_zones (SCD Type 1 — full refresh)
│   └── transform_trips (SHA-256 surrogate key, filter, dedup)
│
├── gold/
│   ├── daily_revenue (daily aggregation)
│   ├── zone_stats (zone × month aggregation)
│   └── hourly_patterns (hourly demand with peak zone)
│
└── dq_check (6 data quality checks → PostgreSQL)
```

### 5.2 Idempotency Strategy

| Layer | Strategy | Behavior on Re-run |
|---|---|---|
| Bronze | Append with dedup key | New records appended, duplicates have same surrogate key |
| Silver | overwritePartitions | Entire partition overwritten with latest transformation |
| Gold | overwritePartitions | Entire partition recalculated and overwritten |

### 5.3 Failure Handling

- **Retry:** All tasks retry 2 times with 5-minute delay
- **Flag Tracking:** `ops.flag_job_etl` tracks R/S/F status per DAG
- **DQ Quarantine:** Failed checks logged to `ops.dq_check_result`
- **Alerting:** Airflow email on failure (configurable)

---

## 6. Data Quality Framework

| # | Check | Type | Expected | Behavior on Fail |
|---|---|---|---|---|
| 1 | pickup_datetime not null | not_null | 0 violations | Log + WARN |
| 2 | trip_id uniqueness | unique | 0 duplicates | Log + FAIL |
| 3 | fare_amount range | range | 0 out-of-range | Log + WARN |
| 4 | Zone referential integrity | referential | 0 orphan FKs | Log + WARN |
| 5 | Minimum row count | row_count | >100K rows | Log + FAIL |
| 6 | Gold freshness | freshness | >0 records | Log + FAIL |

---

## 7. Observability

| Metric | Implementation | Purpose |
|---|---|---|
| Job Duration | structlog timestamp at start/end | Performance monitoring |
| Records Processed | Count at each pipeline stage | Data volume tracking |
| Data Freshness | Hours since latest cob_dt | SLA monitoring |
| DQ Pass Rate | % of checks passing | Quality trending |

---

## 8. Serving Layer

### Track A: Streamlit Dashboard

Three business questions answered via interactive charts:

1. **Daily Revenue Trends** — Dual-axis bar+line chart (trips vs revenue over time)
2. **Zone Revenue Performance** — Bar chart + scatter plot (top zones by revenue, pickups vs revenue)
3. **Hourly Demand Patterns** — Bar chart + line chart (trips by hour, avg fare by hour)

All queries execute via Trino against the Iceberg Gold layer — no data movement or caching.

---

## 9. Trade-offs & Future Improvements

| Decision | Trade-off | Future Improvement |
|---|---|---|
| Single Spark worker | Limited parallelism; ~30min for full year | Scale to 4+ workers for <10min processing |
| Manual trigger only | No scheduled updates | Add cron schedule (daily/weekly) |
| overwritePartitions for Silver | Full partition rewrite on each run | Implement MERGE for incremental updates |
| No streaming | Batch-only processing | Add Kafka + Spark Structured Streaming |
| Local-only deployment | No cloud redundancy | Deploy to GCP/AWS with Terraform |
