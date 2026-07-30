# 🎯 Demo Walkthrough — NYC TLC Trip Data Lakehouse

> Hướng dẫn demo chi tiết từ đầu đến cuối cho buổi phỏng vấn
> Nexlab Data Engineer Entrance Test

---

## Mục Lục

1. [Mở đầu — Giới thiệu dự án](#1-mở-đầu--giới-thiệu-dự-án)
2. [Kiến trúc tổng quan (Architecture)](#2-kiến-trúc-tổng-quan)
3. [Tech Stack & Lựa chọn công nghệ](#3-tech-stack--lựa-chọn-công-nghệ)
4. [Data Source & Data Model](#4-data-source--data-model)
5. [Pipeline — ETL Flow chi tiết](#5-pipeline--etl-flow-chi-tiết)
6. [Data Quality Framework](#6-data-quality-framework)
7. [Dashboard — Serving Layer](#7-dashboard--serving-layer)
8. [CI/CD & DevOps](#8-cicd--devops)
9. [Troubleshooting & Trade-offs](#9-troubleshooting--trade-offs)
10. [Hướng dẫn chạy Demo thực tế](#10-hướng-dẫn-chạy-demo-thực-tế)

---

## 1. Mở đầu — Giới thiệu dự án

### Câu hỏi mở đầu

> "Em hãy giới thiệu về dự án và bài toán kinh doanh mà dự án giải quyết."

### Trả lời

**Project:** NYC TLC Trip Data Lakehouse — Xây dựng nền tảng dữ liệu cho dữ liệu chuyến taxi NYC

**Bài toán:** Phân tích 78+ triệu chuyến taxi NYC (2023) để trả lời 3 câu hỏi kinh doanh:
1. Xu hướng doanh thu hàng ngày thay đổi thế nào?
2. Khu vực nào tạo ra nhiều doanh thu nhất?
3. Giờ cao điểm là khi nào?

**Kết quả đạt được:**
```
┌─────────────────────────────────────────────────────┐
│  📊 78M+ records  →  7 Iceberg tables              │
│  ⏱️  ~27 phút pipeline runtime (toàn bộ 2023)      │
│  ✅ 18 DQ checks → all PASS                         │
│  📈 Dashboard EN/VI với 4 KPI + 3 charts           │
│  🔄 Idempotent — chạy lại không bị duplicate        │
│  🚀 CI/CD với GitHub Actions (6 jobs)              │
└─────────────────────────────────────────────────────┘
```

---

## 2. Kiến trúc tổng quan

### Câu hỏi

> "Kiến trúc của dự án hoạt động thế nào?"

### Trả lời

**Medallion Architecture — 3 tầng dữ liệu:**

```
                    ┌─────────────────────────────────────────┐
                    │            SERVING LAYER                 │
                    │  Streamlit Dashboard (:8501)             │
                    │  → Queries Trino (Gold) + PostgreSQL (DQ)│
                    └──────────────┬──────────────────────────┘
                                   │
                    ┌──────────────▼──────────────────────────┐
                    │            QUERY LAYER                   │
                    │  Apache Trino 435 (:8088)                │
                    │  → Iceberg REST Catalog                  │
                    └──────────────┬──────────────────────────┘
                                   │
┌──────────────────────────────────▼──────────────────────────┐
│                   PROCESSING LAYER                          │
│  Apache Spark 3.5 (1 Master + 1 Worker)                     │
│  SparkSubmitOperator via Apache Airflow 2.10                 │
└──────────────────────────────────┬──────────────────────────┘
                                   │
┌──────────────────────────────────▼──────────────────────────┐
│                   STORAGE LAYER                             │
│  ┌─────────────┐  ┌──────────────────┐  ┌───────────────┐  │
│  │    MinIO     │  │  Iceberg REST    │  │  PostgreSQL   │  │
│  │  (S3-compat) │  │    Catalog       │  │  (metadata)   │  │
│  │   :9000      │  │    :8181         │  │    :5432      │  │
│  └─────────────┘  └──────────────────┘  └───────────────┘  │
└────────────────────────────────────────────────────────────┘
```

### Docker Services (10 services, ~7GB RAM)

```
┌─────────────────────────────────────────────────────────────┐
│                    Docker Network: nexlab_net                │
│                                                             │
│  ┌──────────┐  ┌──────────┐  ┌───────────┐  ┌──────────┐  │
│  │PostgreSQL│  │  MinIO   │  │ Iceberg   │  │  Trino   │  │
│  │  :5432   │  │  :9000   │  │ REST      │  │  :8088   │  │
│  │  400MB   │  │  384MB   │  │  :8181    │  │  1200MB  │  │
│  │          │  │          │  │  384MB    │  │          │  │
│  └──────────┘  └──────────┘  └───────────┘  └──────────┘  │
│                                                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────┐  │
│  │ Spark Master │  │ Spark Worker │  │   Streamlit      │  │
│  │   :7077      │  │   :8089      │  │    :8501         │  │
│  │   1200MB     │  │   1600MB     │  │    512MB         │  │
│  └──────────────┘  └──────────────┘  └──────────────────┘  │
│                                                             │
│  ┌──────────────────┐  ┌─────────────────────────────────┐  │
│  │ Airflow Webserver │  │ Airflow Scheduler               │  │
│  │     :8080         │  │     (no port)                    │  │
│  │     800MB         │  │     1300MB                       │  │
│  └──────────────────┘  └─────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

---

## 3. Tech Stack & Lựa chọn công nghệ

### Câu hỏi

> "Tại sao chọn các công nghệ này? Có alternative nào không?"

### Trả lời

| Layer | Chọn | Tại sao | Alternative |
|-------|------|---------|-------------|
| **Storage** | MinIO (S3-compat) | Free, local, S3-compatible | AWS S3 (cần account), HDFS (phức tạp) |
| **Table Format** | Apache Iceberg | Schema evolution, REST catalog, multi-engine | Delta Lake (Spark-only), Hive (legacy) |
| **Catalog** | Iceberg REST | Single container, HTTP API | Hive Metastore (cần MySQL) |
| **Processing** | Apache Spark 3.5 | Native Iceberg, scale, fault tolerance | Pandas (OOM), Polars (no Iceberg) |
| **Query** | Apache Trino | MPP, ANSI SQL, Iceberg native | Presto, Spark SQL |
| **Orchestration** | Apache Airflow | Industry standard, SparkSubmitOperator | Dagster, Prefect |
| **Metadata** | PostgreSQL 15 | Row-level updates, ACID, fast queries | Iceberg (batch only) |
| **Dashboard** | Streamlit | Python-native, Plotly, bilingual | Grafana, Superset |
| **CI/CD** | GitHub Actions | Free, integrates with repo | GitLab CI, Jenkins |

### Code Example — Spark Session

```python
# jobs/shared/spark_session.py
spark = SparkSession.builder \
    .appName("nexlab-pipeline") \
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.lakehouse.type", "REST") \
    .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181") \
    .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://minio:9000") \
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
    .getOrCreate()
```

---

## 4. Data Source & Data Model

### Câu hỏi

> "Dữ liệu từ đâu? Mô hình dữ liệu thế nào?"

### Trả lời

**Source:** NYC TLC (Taxi & Limousine Commission) — Yellow Taxi Trip Records 2023

```
┌─────────────────────────────────────────────────┐
│  Source: 12 Parquet files (2023-01 to 2023-12)  │
│  Size: ~18GB on disk                            │
│  Records: 78M+ rows                             │
│  Schema: 20 columns (VendorID, pickup/dropoff,  │
│          fare, tip, distance, etc.)              │
└─────────────────────────────────────────────────┘
```

### Star Schema

```
                    ┌─────────────────┐
                    │   dim_zones     │
                    │  (265 rows)     │
                    │  SCD Type 1     │
                    └────────┬────────┘
                             │
              ┌──────────────┼──────────────┐
              │ zone_id      │ zone_id      │
              │ (pickup)     │ (dropoff)    │
              │              │              │
    ┌─────────▼──────────────▼──────────────▼─────────┐
    │              fact_trips (74M rows)               │
    │  trip_id | pickup_datetime | fare_amount | ...   │
    └───────────────────────┬─────────────────────────┘
                            │
              ┌─────────────┼─────────────┐
              │             │             │
    ┌─────────▼───┐  ┌──────▼──────┐  ┌──▼──────────────┐
    │daily_revenue│  │ zone_stats  │  │hourly_patterns  │
    │ (747 rows)  │  │ (6,328 rows)│  │  (168 rows)     │
    │ grain: day  │  │grain:zone/  │  │grain: hour/day  │
    └─────────────┘  │   month     │  └─────────────────┘
                     └─────────────┘
```

### DDL — 7 Iceberg Tables

```sql
-- Bronze: raw data
lakehouse.bronze.yellow_trips    (19 cols + 3 meta, PARTITIONED BY MONTH(cob_dt))
lakehouse.bronze.taxi_zones      (4 cols)

-- Silver: cleansed, star schema
lakehouse.silver.fact_trips      (16 cols + cob_dt, PARTITIONED BY cob_dt)
lakehouse.silver.dim_zones       (6 cols, SCD Type 1)

-- Gold: business aggregations
lakehouse.gold.mart_daily_revenue   (9 cols, grain: day)
lakehouse.gold.mart_zone_stats      (9 cols, grain: zone × month)
lakehouse.gold.mart_hourly_patterns (7 cols, grain: hour × day)
```

---

## 5. Pipeline — ETL Flow chi tiết

### Câu hỏi

> "Pipeline hoạt động thế nào? Mỗi bước xử lý gì?"

### DAG Structure

```
Airflow DAG: nyctlc_pipeline_dag
Schedule: Manual trigger
Retry: 2 retries × 5 min delay

┌──────────────────┐
│  bronze/          │
│  ingest_trips     │  ← SparkSubmitOperator
└────────┬─────────┘
         │
┌────────▼─────────┐     ┌──────────────────┐
│  silver/          │────▶│  silver/          │
│  transform_zones  │     │  transform_trips  │
└──────────────────┘     └────────┬─────────┘
                                   │
                    ┌──────────────┼──────────────┐
                    │              │              │
         ┌──────────▼──┐  ┌───────▼───────┐  ┌──▼──────────────┐
         │gold/daily_  │  │gold/zone_     │  │gold/hourly_     │
         │revenue      │  │stats          │  │patterns         │
         └──────────┬──┘  └───────┬───────┘  └──┬──────────────┘
                    │              │              │
                    └──────────────┼──────────────┘
                                   │
                         ┌─────────▼─────────┐
                         │    dq_check       │  ← PythonOperator
                         │  (18 checks)      │
                         └───────────────────┘
```

### Step-by-Step Flow

#### Step 1: Bronze — Ingestion

```python
# jobs/bronze/ingest_trips.py
# Đọc 12 Parquet files, union, thêm metadata

Input:  data/raw/yellow_tripdata_2023-*.parquet (12 files)
Output: lakehouse.bronze.yellow_trips (~78M rows)

Logic:
1. Đọc từng file Parquet (tránh mixed INT32/INT64 schema)
2. Select 19 expected columns
3. Rename to snake_case (VendorID → vendor_id)
4. Cast explicit types (LongType, TimestampType, etc.)
5. Thêm metadata: _source_file, _ingested_at, cob_dt
6. Write mode: append (idempotent via file tracking)
```

#### Step 2: Silver — Zones Transform

```python
# jobs/silver/transform_zones.py
# Full refresh SCD Type 1 cho 265 zones

Input:  lakehouse.bronze.taxi_zones (265 rows)
Output: lakehouse.silver.dim_zones (265 rows)

Logic:
1. Rename: LocationID → zone_id, Zone → zone_name, Borough → borough
2. Add SCD metadata: effective_from, effective_to, is_current
3. Write mode: createOrReplace (full refresh)
```

#### Step 3: Silver — Trips Transform

```python
# jobs/silver/transform_trips.py
# Cleansing, dedup, DQ filtering

Input:  lakehouse.bronze.yellow_trips (~78M rows)
Output: lakehouse.silver.fact_trips (~74M rows after filtering)

Logic:
1. Generate SHA-256 surrogate key (trip_id)
   = SHA2(vendor_id|pickup_datetime|dropoff_datetime|pickup_zone_id|dropoff_zone_id)
2. Rename columns (pickup_location_id → pickup_zone_id, etc.)
3. Calculate trip_duration_min = (dropoff - pickup) / 60
4. DQ Filtering:
   - fare_amount: 0 < fare < 1000
   - trip_distance: 0 < distance < 500
   - trip_duration: 0 < duration < 360 min
   - passenger_count: 0 < passengers ≤ 9
   - Non-null pickup/dropoff timestamps
5. Select 17 final columns
6. Write mode: overwritePartitions (idempotent)
```

#### Step 4: Gold — 3 Business Marts (Parallel)

```python
# Gold Marts — chạy song song

# Mart 1: Daily Revenue (grain: 1 row/day)
mart_daily_revenue:
  GROUP BY trip_date
  AGG: total_trips, total_revenue, avg_fare, avg_tip,
       avg_trip_distance, avg_trip_duration_min, unique_pickup_zones
  → 747 rows

# Mart 2: Zone Stats (grain: 1 row/zone/month)
mart_zone_stats:
  JOIN fact_trips LEFT JOIN dim_zones ON pickup_zone_id
  GROUP BY zone_id, zone_name, borough, stat_month
  AGG: total_pickups, total_revenue, avg_fare, unique_dropoff_zones
  → 6,328 rows

# Mart 3: Hourly Patterns (grain: 1 row/hour/day)
mart_hourly_patterns:
  GROUP BY trip_date, hour_of_day
  AGG: total_trips, avg_fare, avg_passengers
  + ROW_NUMBER() window → peak_zone_pickup per hour
  → 168 rows
```

#### Step 5: Data Quality Checks

```python
# jobs/gold/run_dq_checks.py (also inline in DAG)
# 18 checks across Silver and Gold tables

Silver fact_trips:
  ✅ not_null: trip_id, pickup_datetime, pickup_zone_id
  ✅ uniqueness: trip_id
  ✅ row_count: ≥ 100,000
  ✅ range: fare_amount [0, 500], tip_amount [0, 200]

Gold marts:
  ✅ not_null: trip_date, total_trips, total_revenue, hour_of_day, zone_id
  ✅ row_count: each mart ≥ 1 row
  ✅ range: total_revenue [0, 100M], hour_of_day [0, 23]

Results → PostgreSQL: ops.dq_check_result
```

---

## 6. Data Quality Framework

### Câu hỏi

> "Data Quality checks hoạt động thế nào? Kết quả lưu ở đâu?"

### Trả lời

```
┌─────────────────────────────────────────────────────┐
│              DQ FRAMEWORK                            │
│                                                     │
│  18 checks × 4 types:                               │
│  ┌─────────────┐  ┌─────────────┐                   │
│  │  not_null   │  │ uniqueness  │                   │
│  │  (9 checks) │  │ (1 check)   │                   │
│  └─────────────┘  └─────────────┘                   │
│  ┌─────────────┐  ┌─────────────┐                   │
│  │   range     │  │ row_count   │                   │
│  │ (4 checks)  │  │ (4 checks)  │                   │
│  └─────────────┘  └─────────────┘                   │
│                                                     │
│  Results → PostgreSQL ops.dq_check_result            │
│  Status: PASS / FAIL / WARN                         │
│  Dashboard shows: ✓ PASS / ✗ FAIL metrics           │
└─────────────────────────────────────────────────────┘
```

### ETL Flag Tracking

```sql
-- PostgreSQL: ops.flag_job_etl
-- Theo dõi status từng job

job_name         | layer  | cob_dt     | status | started_at | finished_at
-----------------|--------|------------|--------|------------|------------
ingest_trips     | bronze | 2023-12-31 | S      | 10:00:00   | 10:05:00
transform_zones  | silver | 2023-12-31 | S      | 10:05:00   | 10:06:00
transform_trips  | silver | 2023-12-31 | S      | 10:06:00   | 10:15:00
daily_revenue    | gold   | 2023-12-31 | S      | 10:15:00   | 10:16:00
zone_stats       | gold   | 2023-12-31 | R      | 10:15:00   | NULL
hourly_patterns  | gold   | 2023-12-31 | S      | 10:15:00   | 10:16:00

Status: R=Running, S=Success, F=Failed
```

---

## 7. Dashboard — Serving Layer

### Câu hỏi

> "Dashboard hiển thị gì? Kết nối với data source thế nào?"

### Trả lời

```
┌─────────────────────────────────────────────────────┐
│  Streamlit Dashboard (localhost:8501)                │
│                                                     │
│  ┌───────────────────────────────────────────────┐  │
│  │  Sidebar: Language (EN/VI) | Date Filter      │  │
│  └───────────────────────────────────────────────┘  │
│                                                     │
│  ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐  │
│  │ 🚕 Total│ │ 💰 Total│ │ 🎫 Avg  │ │ 💵 Avg  │  │
│  │  Trips  │ │ Revenue │ │  Fare   │ │  Tip    │  │
│  │ 74.5M   │ │ $1.88B  │ │ $17.59  │ │ $3.12   │  │
│  └─────────┘ └─────────┘ └─────────┘ └─────────┘  │
│                                                     │
│  📊 Q1: Daily Revenue Trends                       │
│  ┌───────────────────────────────────────────────┐  │
│  │  Bar (trips) + Line (revenue) dual-axis chart │  │
│  └───────────────────────────────────────────────┘  │
│                                                     │
│  🗺️ Q2: Zone Revenue Performance                   │
│  ┌──────────────────┐ ┌──────────────────────────┐  │
│  │ Top 10 bar chart │ │ Pickups vs Revenue scatter│  │
│  └──────────────────┘ └──────────────────────────┘  │
│                                                     │
│  ⏰ Q3: Hourly Demand Patterns                      │
│  ┌──────────────────┐ ┌──────────────────────────┐  │
│  │ Trips by hour    │ │ Avg fare by hour (line)   │  │
│  └──────────────────┘ └──────────────────────────┘  │
│                                                     │
│  ✅ Data Quality Status                             │
│  ┌───────────────────────────────────────────────┐  │
│  │  DQ Results Table (from PostgreSQL)           │  │
│  └───────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────┘
```

### Code Connection

```python
# Dashboard kết nối Trino (Gold) + PostgreSQL (DQ)

# Trino → Gold layer
@st.cache_resource
def get_trino_connection():
    return trino_connect(host="trino", port=8080, catalog="lakehouse", schema="gold")

# PostgreSQL → DQ results
@st.cache_resource
def get_pg_connection():
    return psycopg2.connect(host="postgres", port=5432, ...)
```

---

## 8. CI/CD & DevOps

### Câu hỏi

> "CI/CD pipeline kiểm tra những gì?"

### Trả lời

```
┌─────────────────────────────────────────────────────┐
│  GitHub Actions CI Pipeline                          │
│  Trigger: Push to main/develop                       │
│                                                     │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │
│  │ Lint &      │  │ Unit Tests  │  │ Integration │ │
│  │ Format      │  │ (PySpark)   │  │ Tests       │ │
│  │ ruff+black  │  │ pytest      │  │ pytest      │ │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘ │
│         │                │                │         │
│  ┌──────▼──────┐  ┌──────▼──────┐  ┌──────▼──────┐ │
│  │ Security    │  │ Docker      │  │ Full Stack  │ │
│  │ Scan        │  │ Build       │  │ Validation  │ │
│  │ secrets     │  │ 3 images    │  │ (main only) │ │
│  └─────────────┘  └─────────────┘  └─────────────┘ │
└─────────────────────────────────────────────────────┘
```

| Job | Tool | Kiểm tra |
|-----|------|---------|
| **Lint** | ruff | Code style, unused imports, syntax |
| **Format** | black | Consistent formatting (100 char line) |
| **Unit Tests** | pytest + PySpark | Surrogate key, DQ filter, schema |
| **Integration** | pytest | Project structure, configs, no hardcoded secrets |
| **Security** | grep | Scan for passwords, API keys in code |
| **Docker Build** | docker compose | Build 3 custom images (Spark, Airflow, Streamlit) |

---

## 9. Troubleshooting & Trade-offs

### Câu hỏi

> "Nếu Spark OOM thì xử lý thế nào? Trade-offs của dự án?"

### Trả lời

### Common Failures

| Issue | Cause | Fix |
|-------|-------|-----|
| **Spark OOM** | Executor memory quá thấp | Tăng `spark.executor.memory` lên 2g |
| **MinIO connection** | Service chưa ready | Kiểm tra health check, restart |
| **Iceberg timeout** | REST catalog overloaded | Tăng timeout, check network |
| **DAG not showing** | Syntax error hoặc mount sai | Kiểm tra logs `docker compose logs airflow-scheduler` |
| **Trino catalog not found** | REST catalog chưa expose | Kiểm tra `http://localhost:8181/v1/config` |

### Trade-offs

| Quyết định | Advantage | Disadvantage |
|------------|-----------|-------------|
| **1 Worker Spark** | Đơn giản, ít resource | Chậm hơn với multi-node |
| **MinIO thay vì S3** | Local, free, S3-compatible | Không production-ready |
| **SCD Type 1 cho zones** | Đơn giản, không duplicate | Không giữ history |
| **Manual trigger DAG** | Đơn giản cho demo | Không auto-schedule |
| **Streamlit thay vì Grafana** | Python-native, Plotly | Không production-grade |

---

## 10. Hướng dẫn chạy Demo thực tế

### Chuẩn bị (Trước buổi phỏng vấn)

```bash
# 1. Clone repo
git clone https://github.com/minzi03/nexlab_data_platform.git
cd nexlab_data_platform

# 2. Setup environment
cp .env.example .env
# Edit .env với secrets

# 3. Download data (~18GB)
make download

# 4. Start all services
make up
# Đợi ~2 phút cho tất cả services healthy

# 5. Verify services
docker compose ps
# Tất cả services nên ở status "Up"
```

### Demo Flow (Trong buổi phỏng vấn)

#### Phase 1: Architecture Overview (5 phút)

```bash
# Show project structure
tree -L 2 -I '__pycache__|.pyc|.ruff_cache'

# Show docker-compose services
docker compose ps

# Show all services running
docker compose logs --tail=5
```

**Talking points:**
- "Medallion Architecture với 3 tầng: Bronze → Silver → Gold"
- "10 Docker services, ~7GB RAM total"
- "Iceberg REST Catalog cho multi-engine access"

#### Phase 2: Pipeline Demo (10 phút)

```bash
# Show DAG structure
cat dags/nyctlc_pipeline_dag.py | head -50

# Show ETL jobs
ls -la jobs/bronze/ jobs/silver/ jobs/gold/

# Trigger pipeline via Airflow UI
# → Mở browser: http://localhost:8080
# → Login: admin/admin
# → Tìm DAG: nyctlc_pipeline_dag
# → Click "Trigger DAG"

# Monitor progress
docker compose logs -f airflow-scheduler
```

**Talking points:**
- "Bronze: append-only, metadata columns"
- "Silver: SHA-256 surrogate key, DQ filtering"
- "Gold: pre-aggregated marts cho dashboard"

#### Phase 3: Data Quality Demo (5 phút)

```bash
# Show DQ results in PostgreSQL
docker compose exec postgres psql -U nexlab -d nexlab_airflow -c \
  "SELECT check_name, status, actual_value FROM ops.dq_check_result ORDER BY created_at DESC LIMIT 18;"

# Show ETL flags
docker compose exec postgres psql -U nexlab -d nexlab_airflow -c \
  "SELECT * FROM ops.flag_job_etl ORDER BY started_at;"
```

**Talking points:**
- "18 DQ checks: not_null, uniqueness, range, row_count"
- "ETL flag tracking: R → S/F status"
- "Idempotent: overwritePartitions cho Silver/Gold"

#### Phase 4: Dashboard Demo (5 phút)

```bash
# Show dashboard
# → Mở browser: http://localhost:8501

# Show Trino query
docker compose exec trino trino --catalog lakehouse --schema gold -e \
  "SELECT trip_date, total_trips, total_revenue FROM gold.mart_daily_revenue WHERE cob_dt = DATE '2023-12-31' ORDER BY trip_date LIMIT 10;"
```

**Talking points:**
- "Streamlit + Plotly, bilingual EN/VI"
- "Queries Trino (Gold) + PostgreSQL (DQ)"
- "4 KPI cards + 3 chart sections"

#### Phase 5: Code Review (10 phút)

```bash
# Show code quality
ruff check .
black --check .

# Show tests
pytest tests/ -v

# Show CI/CD
cat .github/workflows/ci.yml
```

**Talking points:**
- "ruff + black cho code quality"
- "pytest + PySpark cho unit tests"
- "GitHub Actions: lint, test, security, Docker build"

#### Phase 6: Q&A Prep (5 phút)

```bash
# Show interview Q&A prep
cat docs/solution/qa_interview.md | head -100
```

**Talking points:**
- "24 câu hỏi phỏng vấn đã prepare"
- "Cover: Iceberg, Spark, Trino, MinIO, Docker, etc."
- "Trade-offs và alternatives"

### Kết thúc Demo

```bash
# Stop services
make down

# Summary
echo "✅ Demo hoàn tất!"
echo "📊 78M+ records processed"
echo "🔄 Idempotent pipeline"
echo "✅ 18 DQ checks passed"
echo "📈 Dashboard EN/VI"
```

---

## Tổng kết cho buổi phỏng vấn

| Category | Talking Point |
|----------|--------------|
| **Problem** | 78M taxi trips → 3 business questions |
| **Architecture** | Medallion (Bronze→Silver→Gold) + Iceberg Lakehouse |
| **Tech Stack** | Spark, Iceberg, Trino, MinIO, Airflow, PostgreSQL, Streamlit |
| **Data Model** | Star Schema: fact_trips + dim_zones |
| **Pipeline** | 6 Spark jobs + 1 DQ check, idempotent |
| **Quality** | 18 DQ checks, ETL flag tracking, structured logging |
| **Serving** | Streamlit dashboard bilingual (EN/VI) |
| **DevOps** | Docker Compose (10 services), GitHub Actions CI/CD |
| **Trade-offs** | 1 worker, MinIO vs S3, SCD Type 1, manual trigger |

---

**Author**: Nguyen Minh Duy
**Date**: 2026-07-30
**Context**: Nexlab Data Engineer Entrance Test — Demo Walkthrough
