# Giải Pháp — NYC TLC Trip Data Lakehouse

**Tác giả:** Nguyen Minh Duy
**Ngày:** Tháng 7, 2026
**Mục đích:** Bài test nhập môn Nexlab Data Engineer

---

## Tổng quan

Hệ thống Lakehouse end-to-end phân tích dữ liệu chuyến đi taxi NYC, xây dựng theo kiến trúc Medallion (Bronze → Silver → Gold) trên nền tảng Apache Iceberg + MinIO.

## Kiến trúc tổng quan

```
┌─────────────────────────────────────────────────────────────────────┐
│                     NEXLAB DATA PLATFORM                            │
│                     Kiến trúc Medallion                             │
│                                                                     │
│  ┌──────────┐    ┌──────────────┐    ┌──────────────────────────┐  │
│  │ Raw Data │───▶│    Spark     │───▶│    Iceberg Lakehouse     │  │
│  │ (MinIO)  │    │   3.5.0      │    │    (REST Catalog)        │  │
│  │ 78M rows │    │   2 nodes    │    │   Bronze → Silver → Gold │  │
│  └──────────┘    └──────────────┘    └──────────────────────────┘  │
│                        │                      │          │          │
│                        ▼                      ▼          ▼          │
│              ┌──────────────────┐    ┌──────────┐ ┌────────────┐  │
│              │   PostgreSQL 15  │    │  Trino   │ │ Streamlit  │  │
│              │  (ops metadata)  │    │   435    │ │Dashboard   │  │
│              │  ETL flags + DQ  │    │ OLAP SQL │ │ EN/VI      │  │
│              └──────────────────┘    └──────────┘ └────────────┘  │
│                                           │          │             │
│              ┌──────────────────┐         │          │             │
│              │    Airflow 2.10  │─────────┘          │             │
│              │  DAG orchestrate │                    │             │
│              └──────────────────┘                    │             │
└─────────────────────────────────────────────────────────────────────┘
```

## Tech Stack

| Thành phần | Công nghệ | Phiên bản |
|---|---|---|
| Distributed Processing | Apache Spark | 3.5.0 |
| Lakehouse Format | Apache Iceberg | 1.4.3 |
| Object Storage | MinIO | RELEASE.2025-09-07 |
| Query Engine | Trino | 435 |
| Orchestration | Apache Airflow | 2.10.0 |
| Serving Layer | Streamlit | 1.30+ |
| Metadata Store | PostgreSQL | 15 |
| CI/CD | GitHub Actions | — |

## Cấu trúc thư mục

```
nexlab_data_platform/
├── docker-compose.yml         # 9 services, ~7GB RAM
├── .env / .env.example        # Config (secrets gitignored)
├── .github/workflows/ci.yml   # CI: lint + test + docker build
├── README.md                  # ≤5 steps quick start
│
├── jobs/                      # ETL Jobs (12 files)
│   ├── shared/                # spark_session, logger, ops (ETL flags)
│   ├── bronze/                # ingest_trips.py
│   ├── silver/                # transform_trips.py, transform_zones.py
│   └── gold/                  # mart_daily_revenue, mart_hourly, mart_zone, dq
│
├── dags/                      # Airflow DAG
├── dashboard/                 # Streamlit (EN/VI)
├── ddl/                       # Iceberg DDL
├── tests/                     # Unit + integration
├── docs/                      # Tài liệu
├── docker/                    # Dockerfiles + configs
└── data/                      # Download script + raw data
```

## Tài liệu liên quan

| File | Nội dung |
|---|---|
| [architecture.md](architecture.md) | Kiến trúc chi tiết |
| [data_model.md](data_model.md) | Mô hình dữ liệu |
| [pipeline.md](pipeline.md) | Pipeline ETL |
| [dashboard.md](dashboard.md) | Dashboard Streamlit |
| [deployment.md](deployment.md) | Hướng dẫn triển khai |
| [troubleshooting.md](troubleshooting.md) | Xử lý sự cố |
