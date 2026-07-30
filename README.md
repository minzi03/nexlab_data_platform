# 🚕 NYC TLC Trip Data Lakehouse

> **Bài Test Nhập Môn Data Engineer — Nexlab Technology**
> Hệ thống Lakehouse end-to-end xử lý dữ liệu taxi NYC với kiến trúc Medallion

---

## 📋 Mục Lục

1. [Giới Thiệu](#1-giới-thiệu)
2. [Yêu Cầu Bài Test](#2-yêu-cầu-bài-test)
3. [Kiến Trúc Hệ Thống](#3-kiến-trúc-hệ-thống)
4. [Tech Stack & Dịch Vụ](#4-tech-stack--dịch-vụ)
5. [Cấu Trúc Dự Án](#5-cấu-trúc-dự-án)
6. [Hướng Dẫn Cài Đặt](#6-hướng-dẫn-cài-đặt)
7. [Pipeline ETL Chi Tiết](#7-pipeline-etl-chi-tiết)
8. [Mô Hình Dữ Liệu](#8-mô-hình-dữ-liệu)
9. [Dashboard](#9-dashboard)
10. [Data Quality](#10-data-quality)
11. [Tài Liệu Hướng Dẫn](#11-tài-liệu-hướng-dẫn)
12. [CI/CD Pipeline](#12-cicd-pipeline)
13. [Troubleshooting](#13-troubleshooting)
14. [License](#14-license)

---

## 1. Giới Thiệu

### 1.1 Mục Tiêu

Xây dựng một **hệ thống Lakehouse end-to-end** phân tích dữ liệu taxi NYC (New York City Taxi & Limousine Commission), áp dụng kiến trúc **Medallion Architecture** (Bronze → Silver → Gold) trên nền tảng open-source.

### 1.2 Dữ Liệu

- **Nguồn**: NYC TLC Yellow Taxi Trip Records (公开 dữ liệu)
- **Phạm vi**: Năm 2022 + 2023 (24 tháng, 12 tháng × 2 năm)
- **Kích thước**: ~78 triệu records, ~24 file Parquet + 1 file CSV lookup (~10GB)
- **Download tự động**: Script `data/download.py` tải từ trang chính thức NYC TLC

### 1.3 Câu Hỏi Kinh Doanh

| # | Câu hỏi | Biểu đồ |
|---|---------|---------|
| Q1 | Xu hướng doanh thu theo ngày trong quý | Bar + Line chart (dual-axis) |
| Q2 | Doanh thu và hiệu suất theo khu vực pickup | Bar chart + Scatter plot |
| Q3 | Nhu cầu theo giờ trong ngày (giờ cao điểm) | Bar chart + Line chart |

---

## 2. Yêu Cầu Bài Test

Theo tài liệu `docs/task/Data Engineer Internship Entrance Project - 1w.docx`:

| Yêu cầu | Trạng thái | File thực hiện |
|----------|-----------|----------------|
| Bronze Layer: Ingest raw Parquet | ✅ | [jobs/bronze/ingest_trips.py](jobs/bronze/ingest_trips.py) |
| Silver Layer: Cleansed fact + dimension | ✅ | [jobs/silver/transform_trips.py](jobs/silver/transform_trips.py), [transform_zones.py](jobs/silver/transform_zones.py) |
| Gold Layer: Business marts | ✅ | [jobs/gold/mart_daily_revenue.py](jobs/gold/mart_daily_revenue.py), [mart_zone_stats.py](jobs/gold/mart_zone_stats.py), [mart_hourly_patterns.py](jobs/gold/mart_hourly_patterns.py) |
| Data Quality checks | ✅ | [jobs/gold/run_dq_checks.py](jobs/gold/run_dq_checks.py) |
| Orchestration (Airflow) | ✅ | [dags/nyctlc_pipeline_dag.py](dags/nyctlc_pipeline_dag.py) |
| Dashboard trực quan hóa | ✅ | [dashboard/app.py](dashboard/app.py) |
| Documentation | ✅ | [docs/solution/](docs/solution/) |
| CI/CD pipeline | ✅ | [.github/workflows/ci.yml](.github/workflows/ci.yml) |

---

## 3. Kiến Trúc Hệ Thống

### 3.1 Kiến Trúc Tổng Quan

![System Architecture](docs/images/system_architecture.png)

**So do kien truc chi tiet — 6 lop cong nghe:**

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                           1. SERVING LAYER                                      │
│                                                                                 │
│   ┌─────────────────────────────────────────────────────────────────────────┐   │
│   │                    STREAMLIT DASHBOARD  (:8501)                         │   │
│   │                                                                         │   │
│   │  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────────────┐   │   │
│   │  │  KPI     │  │   Q1     │  │   Q2     │  │   Q3                 │   │   │
│   │  │  Cards   │  │ Daily    │  │  Zone    │  │   Hourly             │   │   │
│   │  │ 4 metrics│  │ Revenue  │  │ Perf.    │  │   Patterns           │   │   │
│   │  └──────────┘  └──────────┘  └──────────┘  └──────────────────────┘   │   │
│   │                                                                         │   │
│   │  ┌──────────────────────────────────────────────────────────────────┐   │   │
│   │  │  DATA QUALITY PANEL  (18 checks, 83.3% pass rate)               │   │   │
│   │  └──────────────────────────────────────────────────────────────────┘   │   │
│   │                                                                         │   │
│   │  [Song ngu: English / Vietnamese]    [Plotly Interactive Charts]        │   │
│   └─────────────────────────────────────────────────────────────────────────┘   │
│                                        │                                        │
│                              Trino query + PostgreSQL DQ                        │
├────────────────────────────────────────┬────────────────────────────────────────┤
│       2. ORCHESTRATION LAYER           │         QUERY ENGINE LAYER            │
│                                        │                                        │
│   ┌──────────────────────────────┐     │    ┌──────────────────────────────┐   │
│   │     AIRFLOW 2.10             │     │    │       TRINO 435  (:8088)     │   │
│   │                              │     │    │                              │   │
│   │  ┌────────────────────────┐  │     │    │  Iceberg REST Connector      │   │
│   │  │   Webserver (:8080)    │  │     │    │  └── http://iceberg-rest:8181│   │
│   │  │   Admin UI / DAG mgmt  │  │     │    │                              │   │
│   │  └────────────────────────┘  │     │    │  OLAP SQL Queries            │   │
│   │  ┌────────────────────────┐  │     │    │  └── SELECT * FROM gold.*    │   │
│   │  │   Scheduler            │  │     │    │                              │   │
│   │  │   Task execution       │  │     │    └──────────────────────────────┘   │
│   │  └────────────────────────┘  │     │                                        │
│   │  ┌────────────────────────┐  │     │                                        │
│   │  │   SparkSubmitOperator  │  │     │                                        │
│   │  │   → Spark jobs         │  │     │                                        │
│   │  └────────────────────────┘  │     │                                        │
│   └──────────────────────────────┘     │                                        │
├────────────────────────────────────────┴────────────────────────────────────────┤
│                        3. PROCESSING LAYER                                      │
│                                                                                 │
│   ┌─────────────────────────────────────────────────────────────────────────┐   │
│   │                    APACHE SPARK 3.5                                     │   │
│   │                                                                         │   │
│   │  ┌──────────────────┐        ┌──────────────────────────────────────┐   │   │
│   │  │  Spark Master    │ ──────▶│         Spark Worker 1               │   │   │
│   │  │  :7077 / :8081   │        │  1 Core / 1GB Executor Memory        │   │   │
│   │  │  1200MB RAM      │        │  1600MB RAM                          │   │   │
│   │  └──────────────────┘        │                                      │   │   │
│   │                              │  PySpark 3.5 Jobs:                   │   │   │
│   │                              │  ├── ingest_trips.py (Bronze)        │   │   │
│   │                              │  ├── transform_trips.py (Silver)     │   │   │
│   │                              │  ├── transform_zones.py (Silver)     │   │   │
│   │                              │  ├── mart_daily_revenue.py (Gold)    │   │   │
│   │                              │  ├── mart_zone_stats.py (Gold)       │   │   │
│   │                              │  ├── mart_hourly_patterns.py (Gold)  │   │   │
│   │                              │  └── run_dq_checks.py (DQ)           │   │   │
│   │                              └──────────────────────────────────────┘   │   │
│   └─────────────────────────────────────────────────────────────────────────┘   │
│                                        │                                        │
│                              Read/Write Iceberg tables                          │
├────────────────────────────────────────┴────────────────────────────────────────┤
│                      4. LAKEHOUSE LAYER                                         │
│                                                                                 │
│   ┌─────────────────────┐  ┌─────────────────────┐  ┌──────────────────────┐   │
│   │  Iceberg REST       │  │    MinIO S3          │  │  7 Iceberg Tables    │   │
│   │  Catalog (:8181)    │  │  :9000 / :9001       │  │                      │   │
│   │                     │  │                      │  │  BRONZE:             │   │
│   │  Table metadata     │  │  Bucket:             │  │  ├── yellow_trips    │   │
│   │  Schema registry    │  │  nexlab-lakehouse    │  │  │   (78M rows)      │   │
│   │  Partition info     │  │                      │  │  └── taxi_zones      │   │
│   │                     │  │  /warehouse/         │  │      (265 rows)      │   │
│   │  SQLite + S3        │  │  └── Iceberg data    │  │                      │   │
│   │  backend            │  │      files           │  │  SILVER:             │   │
│   │                     │  │                      │  │  ├── fact_trips      │   │
│   │                     │  │                      │  │  │   (74M rows)      │   │
│   │                     │  │                      │  │  └── dim_zones       │   │
│   │                     │  │                      │  │      (265 rows)      │   │
│   │                     │  │                      │  │                      │   │
│   │                     │  │                      │  │  GOLD:               │   │
│   │                     │  │                      │  │  ├── daily_revenue   │   │
│   │                     │  │                      │  │  │   (747 rows)      │   │
│   │                     │  │                      │  │  ├── zone_stats      │   │
│   │                     │  │                      │  │  │   (6,328 rows)    │   │
│   │                     │  │                      │  │  └── hourly_patterns │   │
│   │                     │  │                      │  │      (17,610 rows)   │   │
│   └─────────────────────┘  └─────────────────────┘  └──────────────────────┘   │
│                                                                                 │
├─────────────────────────────────────────────────────────────────────────────────┤
│                      5. METADATA LAYER                                          │
│                                                                                 │
│   ┌─────────────────────────────────────────────────────────────────────────┐   │
│   │                    POSTGRESQL 15  (:5432)                               │   │
│   │                                                                         │   │
│   │  Schema: ops                                                            │   │
│   │  ┌──────────────────────┐  ┌──────────────────────┐  ┌──────────────┐ │   │
│   │  │  flag_job_etl        │  │  dq_check_result     │  │pipeline_runs │ │   │
│   │  │  ──────────────────  │  │  ──────────────────  │  │──────────────│ │   │
│   │  │  job_name            │  │  check_name          │  │dag_id        │ │   │
│   │  │  layer               │  │  table_name          │  │run_id        │ │   │
│   │  │  status (R/S/F)      │  │  check_type          │  │status        │ │   │
│   │  │  cob_dt              │  │  status (PASS/FAIL)  │  │records_proc  │ │   │
│   │  │  created_at          │  │  expected/actual     │  │duration      │ │   │
│   │  └──────────────────────┘  │  cob_dt              │  └──────────────┘ │   │
│   │                            └──────────────────────┘                    │   │
│   └─────────────────────────────────────────────────────────────────────────┘   │
│                                                                                 │
├─────────────────────────────────────────────────────────────────────────────────┤
│                      6. INFRASTRUCTURE                                          │
│                                                                                 │
│   ┌─────────────────────────────────────────────────────────────────────────┐   │
│   │  Docker Compose (11 services, ~7GB RAM)                                 │   │
│   │  Network: nexlab_net (bridge)                                            │   │
│   │  Volumes: postgres-data, minio-data, airflow-logs, iceberg_data         │   │
│   │                                                                         │   │
│   │  GitHub Actions CI/CD:                                                  │   │
│   │  ├── Lint (Ruff + Black)                                               │   │
│   │  ├── Unit Tests (PySpark)                                               │   │
│   │  ├── Integration Tests                                                  │   │
│   │  ├── Security Scan                                                      │   │
│   │  ├── Docker Build                                                       │   │
│   │  └── Full Stack Validation                                              │   │
│   └─────────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────────┘
```

**Giai thich tung lop:**

| Lop | Cong nghe | Chuc nang |
|-----|-----------|-----------|
| **Serving** | Streamlit + Plotly | Dashboard song ngu EN/VI, 4 KPIs, 3 bieu do, DQ panel |
| **Orchestration** | Airflow 2.10 | Dieu phoi 7 tasks qua SparkSubmitOperator, retry 2x |
| **Query Engine** | Trino 435 | OLAP queries truc tiep tren Iceberg tables qua REST connector |
| **Processing** | Spark 3.5 | 1 Master + 1 Worker, 7 PySpark jobs (ingest, transform, aggregate, DQ) |
| **Lakehouse** | Iceberg + MinIO | 7 Iceberg tables (Bronze/Silver/Gold), S3-compatible storage |
| **Metadata** | PostgreSQL 15 | ETL flags (R/S/F), DQ results (18 checks), pipeline audit logs |
| **Infrastructure** | Docker Compose | 11 containers, ~7GB RAM, GitHub Actions CI/CD (6 jobs) |

### 3.2 Medallion Architecture — Chi Tiết Từng Layer

![Medallion Layers](docs/images/medallion_layers.png)

### 3.3 Luồng Dữ Liệu

![Data Flow](docs/images/data_flow.png)

### 3.4 Star Schema — Data Model

![Star Schema](docs/images/star_schema.png)

---

## 4. Tech Stack & Dịch Vụ

### 4.1 Bảng Công Nghệ

| Thành phần | Công nghệ | Phiên bản | Lý do lựa chọn |
|-----------|-----------|-----------|----------------|
| **Distributed Processing** | Apache Spark | 3.5.0 | Industry-standard, native Iceberg, xử lý 78M rows |
| **Lakehouse Format** | Apache Iceberg | 1.4.3 | Open format, schema evolution, time travel |
| **Object Storage** | MinIO | RELEASE.2025-09-07 | S3-compatible, lightweight, self-hosted |
| **Query Engine** | Trino | 435 | Fast OLAP, native Iceberg connector |
| **Orchestration** | Apache Airflow | 2.10.0 | Mature ecosystem, Spark integration |
| **Dashboard** | Streamlit | latest | Rapid prototyping, Python-native |
| **Metadata Store** | PostgreSQL | 15-alpine | Lightweight, JSON support |
| **Data Quality** | PySpark + SQL | - | 18 custom checks |
| **Logging** | structlog | - | Structured JSON logging |
| **Visualization** | Plotly | - | Interactive charts |

### 4.2 Docker Services (11 services)

| Service | Image | Port | Memory | Mục đích |
|---------|-------|------|--------|---------|
| `postgres` | postgres:15-alpine | 5432:5432 | 400MB | Metadata store (ops schema) |
| `minio` | minio/minio:2025-09-07 | 9000:9000, 9001:9001 | 384MB | S3 object storage |
| `mc` | minio/mc:2025-08-13 | - | n/a | Init: tạo bucket, tự exit |
| `iceberg-rest` | tabulario/iceberg-rest:1.6.0 | 8181:8181 | 384MB | Iceberg REST Catalog |
| `spark-master` | nexlab-spark:3.5.0 | 7077:7077, 8081:8081 | 1200MB | Spark master node |
| `spark-worker-1` | nexlab-spark:3.5.0 | 8089:8082 | 1600MB | 1 core, 1g executor |
| `trino` | trinodb/trino:435 | 8088:8080 | 1200MB | OLAP query engine |
| `streamlit` | nexlab-streamlit | 8501:8501 | 512MB | Dashboard |
| `airflow-webserver` | nexlab-airflow:2.10.0 | 8080:8080 | 800MB | Airflow UI |
| `airflow-scheduler` | nexlab-airflow:2.10.0 | - | 1300MB | Airflow scheduler |
| `airflow-init` | nexlab-airflow:2.10.0 | - | n/a | Init: tạo admin user, tự exit |

**Tổng dung lượng**: ~6,980MB (~7GB)

![Docker Services Map](docs/images/docker_services.png)

### 4.3 Custom Docker Images

| Image | Dockerfile | Cài thêm |
|-------|-----------|---------|
| `nexlab-spark:3.5.0` | [docker/spark/Dockerfile](docker/spark/Dockerfile) | iceberg-spark-runtime-1.4.3, iceberg-aws-bundle, hadoop-aws, aws-java-sdk-bundle, postgresql JDBC |
| `nexlab-airflow:2.10.0` | [docker/airflow/Dockerfile](docker/airflow/Dockerfile) | Java 17, pyspark 3.5.3, Spark/Postgres/SQL providers, structlog, pyarrow |
| `nexlab-streamlit` | [docker/streamlit/Dockerfile](docker/streamlit/Dockerfile) | streamlit, plotly, pandas, pyarrow, trino, psycopg2 |

### 4.4 Kết Nối Dịch Vụ

| Service | URL | Đăng nhập |
|---------|-----|----------|
| **Airflow UI** | http://localhost:8080 | admin / admin |
| **Streamlit Dashboard** | http://localhost:8501 | - |
| **MinIO Console** | http://localhost:9001 | minioadmin / minioadmin123 |
| **Spark Master UI** | http://localhost:8081 | - |
| **Trino UI** | http://localhost:8088 | - |
| **PostgreSQL** | localhost:5432 | nexlab / nexlab_secret_2026 (DB: nexlab_airflow) |

---

## 5. Cấu Trúc Dự Án

```
nexlab_data_platform/
│
├── 📄 docker-compose.yml          # Định nghĩa 11 Docker services
├── 📄 .env.example                # Template environment variables
├── 📄 .env                        # Environment variables thực tế
├── 📄 .gitignore                  # Git ignore rules
├── 📄 README.md                   # Tài liệu này
├── 📄 RUN_GUIDE.md                # Hướng dẫn chạy chi tiết (tiếng Việt)
│
├── 📂 .github/
│   └── 📂 workflows/
│       └── 📄 ci.yml              # GitHub Actions: lint + test + docker build
│
├── 📂 data/                       # 🗃️ Data Layer
│   ├── 📄 download.py             # Script tải dữ liệu NYC TLC (có retry)
│   └── 📂 raw/                    # Dữ liệu thô (24 parquet + 1 CSV)
│       ├── yellow_tripdata_2022-01.parquet  # 2022 (12 file)
│       ├── ... (2022-01 → 2022-12)
│       ├── yellow_tripdata_2023-01.parquet  # 2023 (12 file)
│       ├── ... (2023-01 → 2023-12)
│       └── taxi_zone_lookup.csv
│
├── 📂 ddl/                        # 📐 Schema Definitions
│   └── 📄 iceberg_tables.sql      # DDL 7 Iceberg tables (Bronze/Silver/Gold)
│
├── 📂 docker/                     # 🐳 Docker Configurations
│   ├── 📂 airflow/
│   │   └── 📄 Dockerfile          # Airflow image với Java 17 + pyspark
│   ├── 📂 iceberg-rest/
│   │   ├── 📄 catalog.properties  # Iceberg REST catalog config
│   │   └── 📄 entrypoint.sh       # Khởi động REST catalog
│   ├── 📂 postgres/
│   │   └── 📂 init/
│   │       └── 📄 00_init.sql     # Tạo ops schema + 3 tables
│   ├── 📂 spark/
│   │   ├── 📄 Dockerfile          # Spark image với Iceberg + AWS JARs
│   │   └── 📂 conf/
│   │       └── 📄 spark-defaults.conf  # Iceberg catalog + S3A config
│   ├── 📂 streamlit/
│   │   ├── 📄 Dockerfile          # Streamlit image
│   │   └── 📄 requirements.txt    # Python dependencies
│   └── 📂 trino/
│       └── 📂 etc/
│           ├── 📄 config.properties
│           ├── 📄 jvm.config
│           ├── 📄 node.properties
│           └── 📂 catalog/
│               └── 📄 lakehouse.properties  # Iceberg REST connector
│
├── 📂 jobs/                       # ⚙️ ETL Jobs
│   ├── 📂 bronze/
│   │   └── 📄 ingest_trips.py     # Ingest Parquet → Bronze (append)
│   ├── 📂 silver/
│   │   ├── 📄 transform_zones.py  # SCD Type 1 dim_zones (full refresh)
│   │   └── 📄 transform_trips.py  # SHA-256 key + DQ filter → fact_trips
│   ├── 📂 gold/
│   │   ├── 📄 mart_daily_revenue.py   # Aggregation theo ngày
│   │   ├── 📄 mart_zone_stats.py      # Aggregation theo khu vực
│   │   ├── 📄 mart_hourly_patterns.py # Aggregation theo giờ
│   │   └── 📄 run_dq_checks.py       # 18 Data Quality checks → PostgreSQL
│   └── 📂 shared/
│       ├── 📄 spark_session.py    # SparkSession factory (Iceberg + S3)
│       ├── 📄 logger.py           # structlog JSON logging
│       └── 📄 ops.py              # PostgreSQL flag/pipeline tracking
│
├── 📂 dags/                       # 🔄 Airflow DAGs
│   └── 📄 nyctlc_pipeline_dag.py  # DAG chính: 7 tasks, manual trigger
│
├── 📂 dashboard/                  # 📊 Dashboard
│   └── 📄 app.py                  # Streamlit app (EN/VI bilingual)
│
├── 📂 tests/                      # 🧪 Tests
│   ├── 📄 test_integration.py     # Integration tests (structure, YAML, imports)
│   └── 📄 test_transform_trips.py # PySpark unit tests (key, filter, schema)
│
├── 📂 scripts/                    # 🔧 Utility Scripts
│   └── 📄 create_presentation.py  # Tạo PowerPoint từ Nexlab template
│
└── 📂 docs/                       # 📚 Documentation
    ├── 📂 images/                 # Architecture diagrams (7 PNG files)
    │   ├── 🖼️ system_architecture.png
    │   ├── 🖼️ medallion_layers.png
    │   ├── 🖼️ data_flow.png
    │   ├── 🖼️ dag_pipeline.png
    │   ├── 🖼️ star_schema.png
    │   ├── 🖼️ docker_services.png
    │   └── 🖼️ dashboard_mockup.png
    ├── 📄 design.md               # Architecture + data model + trade-offs
    ├── 📄 runbook.md              # 8 failure scenarios + recovery steps
    ├── 📂 solution/               # 📝 Tài liệu giải pháp chi tiết
    │   ├── 📄 README.md           # Tổng quan giải pháp
    │   ├── 📄 architecture.md     # Kiến trúc chi tiết
    │   ├── 📄 data_model.md       # Mô hình dữ liệu
    │   ├── 📄 pipeline.md         # Pipeline ETL
    │   ├── 📄 dashboard.md        # Dashboard Streamlit
    │   ├── 📄 deployment.md       # Hướng dẫn triển khai
    │   ├── 📄 troubleshooting.md  # Xử lý sự cố
    │   ├── 📄 report.md           # Báo cáo đầy đủ
    │   ├── 📄 presentation.md     # Nội dung slide (22 slides)
    │   └── 📄 NYC_TLC_Presentation.pptx  # File PowerPoint
    └── 📂 task/                   # 📋 Tài liệu bài test
        ├── 📄 Data Engineer Internship Entrance Project - 1w.docx
        ├── 📄 Nexlab_SDD_Intern_Playbook (1).pdf
        └── 📄 Nexlab_Slide_Template_2026.pptx
```

---

## 6. Hướng Dẫn Cài Đặt

### 6.1 Yêu cầu hệ thống

- **OS**: Windows 10/11, macOS, hoặc Linux
- **Docker Desktop**: ≥ 4.0 (cùng Docker Compose v2)
- **RAM**: ≥ 8GB (khuyến nghị 16GB)
- **Disk**: ≥ 15GB trống (data ~10GB + images ~5GB)
- **Python**: 3.10+ (chỉ dùng cho download data)

### 6.2 Cài đặt nhanh

```bash
# 1. Clone repository
git clone <repo-url>
cd nexlab_data_platform

# 2. Copy environment variables
cp .env.example .env

# 3. Download dữ liệu NYC TLC (~10GB, ~10 phút)
python data/download.py
# → Tạo thư mục data/raw/ với 24 file Parquet + 1 CSV (2022 + 2023)

# 4. Build và khởi động tất cả services
docker compose up -d --build
# → 11 services sẽ chạy (xem docker compose ps)

# 5. Khởi tạo Airflow
docker compose exec airflow-webserver airflow db migrate
docker compose exec airflow-webserver airflow users create \
  --username admin --password admin \
  --firstname Admin --lastname User \
  --role Admin --email admin@example.com
```

### 6.3 Chạy Pipeline

```bash
# Trigger DAG thủ công từ Airflow UI
# http://localhost:8080 → Enable → Trigger DAG
# Hoặc qua CLI:
docker compose exec airflow-webserver airflow dags trigger nyctlc_pipeline_dag
```

### 6.4 Truy cập Services

| Service | URL | Đăng nhập |
|---------|-----|----------|
| 📊 Dashboard | http://localhost:8501 | - |
| 🔄 Airflow UI | http://localhost:8080 | admin / admin |
| 🗄️ MinIO Console | http://localhost:9001 | minioadmin / minioadmin123 |
| ⚡ Spark Master | http://localhost:8081 | - |
| 🔍 Trino | http://localhost:8088 | - |

### 6.5 Dừng hệ thống

```bash
# Dữ liệu vẫn giữ nguyên trong Docker volumes
docker compose down

# Dữ liệu hoàn toàn
docker compose down -v
```

---

## 7. Pipeline ETL Chi Tiết

### 7.1 DAG Structure

**DAG ID**: `nyctlc_pipeline_dag`
**Schedule**: Manual trigger (chưa có cron)
**Retry**: 2 lần, delay 5 phút

![Airflow DAG Pipeline](docs/images/dag_pipeline.png)

### 7.2 Bronze Layer

| Job | Input | Output | Logic |
|-----|-------|--------|-------|
| `ingest_trips.py` | Parquet files (`data/raw/`) | `bronze.yellow_trips` | Đọc file individual, thêm metadata, append vào Iceberg |
| `ingest_trips.py` | `taxi_zone_lookup.csv` | `bronze.taxi_zones` | Tạo bảng zone reference |

**Metadata columns**: `_source_file`, `_ingested_at`, `cob_dt`

### 7.3 Silver Layer

| Job | Input | Output | Logic |
|-----|-------|--------|-------|
| `transform_zones.py` | `bronze.taxi_zones` | `silver.dim_zones` | Full refresh (SCD Type 1) với `effective_from`, `effective_to`, `is_current` |
| `transform_trips.py` | `bronze.yellow_trips` | `silver.fact_trips` | SHA-256 surrogate key, filter DQ, dedup |

**DQ Filters** (Silver):
- `fare_amount`: 0 ≤ fare ≤ 1,000
- `trip_distance`: 0 ≤ distance ≤ 500
- `trip_duration`: 0 < duration ≤ 360 phút
- `passenger_count`: 0 < passengers ≤ 9

### 7.4 Gold Layer

| Job | Input | Output | Câu hỏi |
|-----|-------|--------|---------|
| `mart_daily_revenue.py` | `fact_trips` | `mart_daily_revenue` | Q1: Xu hướng doanh thu theo ngày |
| `mart_zone_stats.py` | `fact_trips` + `dim_zones` | `mart_zone_stats` | Q2: Hiệu suất theo khu vực |
| `mart_hourly_patterns.py` | `fact_trips` | `mart_hourly_patterns` | Q3: Nhu cầu theo giờ |

### 7.5 Idempotency Strategy

| Layer | Strategy | Lý do |
|-------|----------|-------|
| Bronze | Append (first run createOrReplace) | Raw data append-only |
| Silver | `overwritePartitions` | Xử lý lại nếu có data sai |
| Gold | `overwritePartitions` | Aggregation thay đổi khi data mới |
| DQ | Insert mới mỗi lần chạy | Lưu lịch sử check |

---

## 8. Mô Hình Dữ Liệu

### 8.1 Schema Overview

```
lakehouse (Catalog)
├── bronze
│   ├── yellow_trips          # 78M rows, partitioned by month
│   └── taxi_zones            # 265 rows (reference data)
├── silver
│   ├── fact_trips            # 74M rows, partitioned by cob_dt
│   └── dim_zones             # 265 rows (SCD Type 1)
└── gold
    ├── mart_daily_revenue    # 747 rows (31 days × ~24 months)
    ├── mart_zone_stats       # 6,328 rows (265 zones × 24 months)
    └── mart_hourly_patterns  # 168 rows (24 hours × 7 days)
```

### 8.2 Key Tables

#### `silver.fact_trips` (Star Schema Fact Table)

| Column | Type | Mô tả |
|--------|------|-------|
| `trip_id` | STRING | SHA-256 surrogate key |
| `vendor_id` | INT | Manufacturer ID |
| `pickup_datetime` | TIMESTAMP | Pickup time |
| `dropoff_datetime` | TIMESTAMP | Dropoff time |
| `pickup_zone_id` | INT | FK → dim_zones |
| `dropoff_zone_id` | INT | FK → dim_zones |
| `passenger_count` | INT | Number of passengers |
| `trip_distance` | DOUBLE | Distance in miles |
| `fare_amount` | DOUBLE | Base fare |
| `tip_amount` | DOUBLE | Tip amount |
| `total_amount` | DOUBLE | Total fare |
| `payment_type` | INT | Payment method |
| `trip_duration_min` | DOUBLE | Derived: dropoff - pickup |
| `cob_dt` | DATE | Partition key |

#### `silver.dim_zones` (SCD Type 1)

| Column | Type | Mô tả |
|--------|------|-------|
| `zone_id` | INT | NYC TLC zone ID |
| `zone_name` | STRING | Zone name |
| `borough` | STRING | Borough name |
| `effective_from` | TIMESTAMP | SCD metadata |
| `effective_to` | TIMESTAMP | SCD metadata |
| `is_current` | BOOLEAN | Current record flag |

---

## 9. Dashboard

### 9.1 Tính Năng

![Dashboard Mockup](docs/images/dashboard_mockup.png)

- **Song ngữ**: English / Vietnamese (selector ở sidebar)
- **4 KPI Cards**: Tổng trips, Doanh thu, Giá vé TB, Tiền boa TB
- **Q1**: Xu hướng doanh thu theo ngày (dual-axis chart)
- **Q2**: Doanh thu theo khu vực (bar + scatter)
- **Q3**: Nhu cầu theo giờ (bar + line)
- **Data Quality**: Bảng kết quả DQ checks

### 9.2 Kết Nối

| Datasource | Mục đích | Library |
|------------|----------|---------|
| Trino (`trino://localhost:8088`) | Query Gold layer | `trino` Python client |
| PostgreSQL (`postgresql://localhost:5432`) | DQ results | `psycopg2` |

### 9.3 File

- [dashboard/app.py](dashboard/app.py) — Streamlit application chính

---

## 10. Data Quality

### 10.1 Kiểm Tra (18 Checks)

| Check Type | Count | Trạng thái |
|-----------|-------|-----------|
| `not_null` | 9 | ✅ PASS |
| `uniqueness` | 1 | ❌ FAIL (95 duplicates) |
| `row_count` | 4 | ✅ PASS |
| `range` | 4 | ❌ FAIL (outliers) |
| **Tổng** | **18** | **15 PASS / 3 FAIL (83.3%)** |

### 10.2 Kết Quả Lưu Trữ

Kết quả DQ check được lưu vào PostgreSQL:

```sql
-- Table: ops.dq_check_result
CREATE TABLE ops.dq_check_result (
    id SERIAL PRIMARY KEY,
    check_name VARCHAR(100),
    check_type VARCHAR(50),    -- not_null, uniqueness, row_count, range
    status VARCHAR(10),        -- PASS, FAIL, WARN
    expected_value TEXT,
    actual_value TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);
```

### 10.3 ETL Status Tracking

```sql
-- Table: ops.flag_job_etl
CREATE TABLE ops.flag_job_etl (
    id SERIAL PRIMARY KEY,
    job_name VARCHAR(100),
    layer VARCHAR(20),         -- bronze, silver, gold
    cob_dt DATE,
    status VARCHAR(1),         -- R=Running, S=Success, F=Failed
    started_at TIMESTAMP,
    finished_at TIMESTAMP
);
```

### 10.4 File

- [jobs/gold/run_dq_checks.py](jobs/gold/run_dq_checks.py) — 18 DQ checks

---

## 11. Tài Liệu Hướng Dẫn

### 11.1 Tài Liệu Giải Pháp (`docs/solution/`)

| File | Mô tả | Link |
|------|-------|------|
| 📄 README.md | Tổng quan giải pháp | [docs/solution/README.md](docs/solution/README.md) |
| 📄 architecture.md | Kiến trúc chi tiết + diagrams | [docs/solution/architecture.md](docs/solution/architecture.md) |
| 📄 data_model.md | Mô hình dữ liệu + schema | [docs/solution/data_model.md](docs/solution/data_model.md) |
| 📄 pipeline.md | Pipeline ETL chi tiết | [docs/solution/pipeline.md](docs/solution/pipeline.md) |
| 📄 dashboard.md | Dashboard Streamlit | [docs/solution/dashboard.md](docs/solution/dashboard.md) |
| 📄 deployment.md | Hướng dẫn triển khai | [docs/solution/deployment.md](docs/solution/deployment.md) |
| 📄 troubleshooting.md | Xử lý sự cố | [docs/solution/troubleshooting.md](docs/solution/troubleshooting.md) |
| 📄 report.md | Báo cáo đầy đủ | [docs/solution/report.md](docs/solution/report.md) |
| 📄 presentation.md | Nội dung slide 22 trang | [docs/solution/presentation.md](docs/solution/presentation.md) |
| 📊 NYC_TLC_Presentation.pptx | File PowerPoint | [docs/solution/NYC_TLC_Presentation.pptx](docs/solution/NYC_TLC_Presentation.pptx) |

### 11.2 Tài Liệu Kỹ Thuật

| File | Mô tả | Link |
|------|-------|------|
| 📄 design.md | Architecture + Trade-offs | [docs/design.md](docs/design.md) |
| 📄 runbook.md | 8 failure scenarios | [docs/runbook.md](docs/runbook.md) |
| 📄 RUN_GUIDE.md | Hướng dẫn chạy chi tiết | [RUN_GUIDE.md](RUN_GUIDE.md) |

### 11.3 Tài Liệu Phỏng Vấn & Demo

| File | Mô tả | Link |
|------|-------|------|
| 📄 qa_interview.md | 24 câu hỏi phỏng vấn Data Engineer | [docs/solution/qa_interview.md](docs/solution/qa_interview.md) |
| 📄 qa_interview.html | Phiên bản HTML của Q&A | [docs/solution/qa_interview.html](docs/solution/qa_interview.html) |
| 📄 qa_interview.pdf | Phiên bản PDF của Q&A | [docs/solution/qa_interview.pdf](docs/solution/qa_interview.pdf) |
| 📄 DEMO_WALKTHROUGH.md | Hướng dẫn demo chi tiết từ A→Z | [docs/solution/DEMO_WALKTHROUGH.md](docs/solution/DEMO_WALKTHROUGH.md) |
| 📄 DEMO_WALKTHROUGH.html | Phiên bản HTML của Demo | [docs/solution/DEMO_WALKTHROUGH.html](docs/solution/DEMO_WALKTHROUGH.html) |
| 📄 DEMO_WALKTHROUGH.pdf | Phiên bản PDF của Demo | [docs/solution/DEMO_WALKTHROUGH.pdf](docs/solution/DEMO_WALKTHROUGH.pdf) |

### 11.4 Tài Liệu Bài Test

| File | Mô tả | Link |
|------|-------|------|
| 📄 Data Engineer Internship... | Yêu cầu bài test | [docs/task/Data Engineer Internship Entrance Project - 1w.docx](docs/task/Data%20Engineer%20Internship%20Entrance%20Project%20-%201w.docx) |
| 📄 Nexlab_SDD_Intern_Playbook | Sổ tay intern | [docs/task/Nexlab_SDD_Intern_Playbook (1).pdf](docs/task/Nexlab_SDD_Intern_Playbook%20(1).pdf) |
| 📄 Nexlab_Slide_Template_2026 | Template PowerPoint | [docs/task/Nexlab_Slide_Template_2026.pptx](docs/task/Nexlab_Slide_Template_2026.pptx) |

### 11.5 Files Chính

| File | Mô tả | Link |
|------|-------|------|
| 📄 docker-compose.yml | Định nghĩa services | [docker-compose.yml](docker-compose.yml) |
| 📄 iceberg_tables.sql | DDL schema | [ddl/iceberg_tables.sql](ddl/iceberg_tables.sql) |
| 📄 nyctlc_pipeline_dag.py | Airflow DAG | [dags/nyctlc_pipeline_dag.py](dags/nyctlc_pipeline_dag.py) |
| 📄 app.py | Dashboard | [dashboard/app.py](dashboard/app.py) |
| 📄 ci.yml | CI/CD | [.github/workflows/ci.yml](.github/workflows/ci.yml) |

---

## 12. CI/CD Pipeline

### 12.1 GitHub Actions (`.github/workflows/ci.yml`)

**6 Jobs tự động chạy trên mọi Pull Request:**

| Job | Mô tả | Thời gian |
|-----|-------|-----------|
| **Lint** | Ruff check + Black format | ~1 min |
| **Unit Tests** | PySpark unit tests (test_transform_trips.py) | ~3 min |
| **Integration Tests** | Kiểm tra cấu trúc dự án, Docker Compose, imports | ~2 min |
| **Security Scan** | Bandit + Safety check dependencies | ~2 min |
| **Docker Build** | Build tất cả images, validate compose syntax | ~5 min |
| **E2E Validation** | Khởi động services, kiểm tra health, query test | ~8 min |

### 12.2 Chạy CI/CD

```bash
# CI tự động chạy khi push/PR đến main
# Để chạy thủ công:
gh workflow run ci.yml

# Xem kết quả:
gh run list --workflow=ci.yml
```

---

## 13. Troubleshooting

### 12.1 Các Sự Cố Thường Gặp

| Sự cố | Nguyên nhân | Giải pháp |
|--------|------------|----------|
| **Port conflict** | Port đã được sử dụng | `docker compose down` trước khi start |
| **Memory limit** | Container bị OOM kill | Tăng memory limit trong docker-compose.yml |
| **Data not found** | Chưa download data | Chạy `python data/download.py` |
| **Airflow DAG không appear** | File mount sai | Kiểm tra volume mount trong docker-compose.yml |
| **Spark job fail** | JAR missing | Rebuild image: `docker compose build --no-cache spark-master` |
| **Trino query fail** | Catalog không kết nối | Kiểm tra `iceberg-rest` service đang chạy |
| **DQ table empty** | Chưa chạy DQ check | Trigger DAG hoặc chạy `run_dq_checks.py` |

### 12.2 Logs

```bash
# Xem logs tất cả services
docker compose logs -f

# Xem logs 1 service cụ thể
docker compose logs -f spark-master
docker compose logs -f airflow-scheduler

# Xem logs Airflow task
docker compose exec airflow-webserver airflow tasks logs nyctlc_pipeline_dag bronze_ingest_trips 2024-01-01
```

### 12.3 Health Check

```bash
# Kiểm tra tất cả services
docker compose ps

# Kiểm tra Spark worker
curl http://localhost:8081

# Kiểm tra Trino
curl http://localhost:8088/v1/info

# Kiểm tra MinIO
curl http://localhost:9000/minio/health/live

# Query test trên Trino
docker compose exec trino trino --catalog lakehouse --schema gold --execute "SELECT COUNT(*) FROM mart_daily_revenue"
```

---

## 14. License

Internal — Nexlab Data Engineer Entrance Test

---

**Author**: Nguyen Minh Duy
**Date**: 2026
**Institution**: UIT (University of Information Technology)
