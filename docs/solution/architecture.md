# Kiến Trúc Chi Tiết

## 1. Tổng quan kiến trúc

Hệ thống được thiết kế theo **Medallion Architecture** — mô hình 3 lớp phổ biến trong Lakehouse:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SERVING LAYER                                        │
│              Streamlit Dashboard (Port 8501)                               │
│         Truy vấn qua Trino → Iceberg REST Catalog                         │
├─────────────────────────────────────────────────────────────────────────────┤
│                        ORCHESTRATION                                        │
│           Apache Airflow 2.10 (LocalExecutor)                             │
│              DAG: nyctlc_pipeline_dag                                      │
├─────────────────────────────────────────────────────────────────────────────┤
│                     DISTRIBUTED PROCESSING                                  │
│        Apache Spark 3.5 (1 Master + 1 Worker)                             │
│        PySpark transformations + Iceberg writes                           │
├─────────────────────────────────────────────────────────────────────────────┤
│                       QUERY ENGINE                                          │
│              Trino 435 (OLAP queries)                                     │
│         Đọc trực tiếp từ Iceberg REST catalog                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                      LAKEHOUSE STORAGE                                      │
│       MinIO (S3) + Iceberg REST Catalog                                   │
│     Bronze → Silver → Gold (Medallion Architecture)                       │
├─────────────────────────────────────────────────────────────────────────────┤
│                       METADATA STORE                                        │
│              PostgreSQL 15 (ops schema)                                    │
│        ETL flags, DQ results, pipeline audit                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

## 2. Giải thích các thành phần

### 2.1 Storage Layer — MinIO + Iceberg

**MinIO** đóng vai trò S3-compatible object storage, lưu trữ dữ liệu thô và Iceberg tables.

**Apache Iceberg** cung cấp:
- **Schema evolution**: Thay đổi schema mà không cần重写 dữ liệu
- **Time travel**: Query dữ liệu tại thời điểm cụ thể
- **Hidden partitioning**: Partition tự động dựa trên `cob_dt`
- **ACID transactions**: Đảm bảo dữ liệu nhất quán

**Iceberg REST Catalog** quản lý metadata:
- URI: `http://iceberg-rest:8181`
- Warehouse: `s3a://nexlab-lakehouse/warehouse`
- Schema registry + table metadata

### 2.2 Processing Layer — Apache Spark

**Spark 3.5** xử lý dữ liệu phân tán:

| Thành phần | Chi tiết |
|---|---|
| Master | Driver, quản lý task scheduling |
| Worker | Executor, thực thi task trên data |
| Memory | Master: 1200MB, Worker: 1600MB |
| Shuffle partitions | 8 (tối ưu cho dataset vừa) |

**Spark-Iceberg integration:**
```python
# Spark catalog config
spark.sql.catalog.lakehouse = org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lakehouse.type = rest
spark.sql.catalog.lakehouse.uri = http://iceberg-rest:8181
spark.sql.catalog.lakehouse.io-impl = org.apache.iceberg.aws.s3.S3FileIO
```

### 2.3 Query Layer — Trino

**Trino 435** query OLAP trên dữ liệu Iceberg:

| Tính năng | Chi tiết |
|---|---|
| Connector | Iceberg REST catalog |
| Latency | Query kết quả trong vài giây |
| Concurrent | Hỗ trợ nhiều query đồng thời |
| UI | http://localhost:8088 |

**Trino-Iceberg config:**
```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://iceberg-rest:8181
iceberg.rest-catalog.warehouse=s3a://nexlab-lakehouse/warehouse
hive.s3.endpoint=http://minio:9000
hive.s3.path-style-access=true
```

### 2.4 Orchestration Layer — Airflow

**Airflow 2.10** quản lý pipeline:

| Tính năng | Chi tiết |
|---|---|
| Executor | LocalExecutor |
| DAG | `nyctlc_pipeline_dag` |
| Schedule | Manual trigger |
| Retry | 2 attempts, 5-min delay |
| Metadata | PostgreSQL (ops schema) |

### 2.5 Metadata Store — PostgreSQL

**PostgreSQL 15** lưu trữ metadata:

```sql
-- Bảng theo dõi ETL flags
CREATE TABLE ops.flag_job_etl (
    job_name VARCHAR(100),
    layer VARCHAR(20),
    status VARCHAR(1),  -- R=Running, S=Success, F=Failed
    cob_dt DATE,
    created_at TIMESTAMP DEFAULT NOW()
);

-- Bảng kết quả DQ checks
CREATE TABLE ops.dq_check_result (
    check_name VARCHAR(100),
    table_name VARCHAR(100),
    check_type VARCHAR(50),
    status VARCHAR(10),  -- PASS, FAIL
    expected_value VARCHAR(100),
    actual_value VARCHAR(100),
    error_message TEXT,
    cob_dt VARCHAR(20),
    created_at TIMESTAMP DEFAULT NOW()
);

-- Bảng audit pipeline runs
CREATE TABLE ops.pipeline_runs (
    id SERIAL PRIMARY KEY,
    dag_id VARCHAR(100),
    run_id VARCHAR(100),
    status VARCHAR(20),
    records_processed BIGINT,
    started_at TIMESTAMP DEFAULT NOW(),
    completed_at TIMESTAMP,
    duration_seconds FLOAT,
    error_message TEXT
);
```

### 2.6 Serving Layer — Streamlit

**Streamlit** hiển thị dashboard:

| Tính năng | Chi tiết |
|---|---|
| Query engine | Trino (Gold layer) |
| Metadata | PostgreSQL (DQ results) |
| Charts | Plotly (interactive) |
| Language | English / Vietnamese |

## 3. Data Flow

```
MinIO (raw/*.parquet)
    │
    ▼
Spark: ingest_trips.py
    │
    ▼
Iceberg: bronze.yellow_trips (78M rows)
Iceberg: bronze.taxi_zones (265 rows)
    │
    ▼
Spark: transform_trips.py + transform_zones.py
    │
    ▼
Iceberg: silver.fact_trips (74M rows)
Iceberg: silver.dim_zones (265 rows)
    │
    ▼
Spark: mart_daily_revenue.py + mart_hourly_patterns.py + mart_zone_stats.py
    │
    ▼
Iceberg: gold.mart_daily_revenue (747 rows)
Iceberg: gold.mart_hourly_patterns (17,610 rows)
Iceberg: gold.mart_zone_stats (6,328 rows)
    │
    ▼
Trino: OLAP queries
    │
    ▼
Streamlit: Dashboard (EN/VI)
```

## 4. Infrastructure Config

### Docker Compose Services

| Service | Image | Port | RAM | Healthcheck |
|---|---|---|---|---|
| postgres | postgres:15-alpine | 5432 | 400m | pg_isready |
| minio | minio/minio | 9000-9001 | 384m | curl /minio/health/live |
| iceberg-rest | tabulario/iceberg-rest | 8181 | 384m | — |
| spark-master | nexlab-spark:3.5.0 | 7077, 8081 | 1200m | — |
| spark-worker-1 | nexlab-spark:3.5.0 | 8089 | 1600m | — |
| trino | trinodb/trino:435 | 8088 | 1200m | curl /v1/status |
| streamlit | nexlab-streamlit:1.30 | 8501 | 512m | curl |
| airflow-webserver | nexlab-airflow:2.10.0 | 8080 | 800m | curl /health |
| airflow-scheduler | nexlab-airflow:2.10.0 | — | 1300m | — |

### Network

```yaml
networks:
  nexlab_net:
    driver: bridge
```

Tất cả services kết nối qua Docker network `nexlab_net`, sử dụng hostname để giao tiếp (ví dụ: `postgres`, `minio`, `iceberg-rest`).

## 5. Security

| Vấn đề | Giải pháp |
|---|---|
| Secrets in code | `.env` file, gitignored |
| Container isolation | Docker network riêng |
| S3 access | IAM-like: access-key + secret-key |
| No public exposure | Ports chỉ expose trên localhost |

## 6. Scalability

| Thành phần | Hiện tại | Có thể mở rộng |
|---|---|---|
| Spark workers | 1 worker (1600MB) | 4+ workers |
| Spark memory | 1600MB/worker | 4GB+/worker |
| MinIO nodes | 1 node | Distributed cluster |
| PostgreSQL | Single instance | Read replicas |
| Trino | Single coordinator | Multiple workers |
