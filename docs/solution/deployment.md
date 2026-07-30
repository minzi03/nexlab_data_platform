# Hướng Dẫn Triển Khai

## 1. Yêu cầu hệ thống

| Thành phần | Yêu cầu tối thiểu | Khuyến nghị |
|---|---|---|
| RAM | 8GB | 16GB |
| CPU | 4 cores | 8 cores |
| Disk | 20GB free | 50GB free |
| Docker | Docker Desktop 4.0+ | Docker Desktop 4.20+ |
| Docker Compose | v2.0+ | v2.20+ |

## 2. Quick Start (≤5 steps)

```bash
# 1. Clone và cấu hình
cp .env.example .env

# 2. Download dữ liệu (12 tháng, ~10GB)
python data/download.py

# 3. Khởi động infrastructure
docker compose up -d --build

# 4. Chạy pipeline qua Airflow
#    Mở Airflow UI: http://localhost:8080 (admin/admin)
#    Enable và trigger DAG: nyctlc_pipeline_dag

# 5. Mở dashboard
#    Streamlit: http://localhost:8501
```

## 3. Chi tiết từng bước

### Bước 1: Clone và cấu hình

```bash
# Clone repository
git clone <repository-url>
cd nexlab_data_platform

# Tạo .env file
cp .env.example .env
```

**Cấu hình .env:**

```bash
# PostgreSQL
POSTGRES_USER=nexlab
POSTGRES_PASSWORD=nexlab_secret_2026
POSTGRES_DB=nexlab_airflow

# MinIO
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin123

# Airflow
AIRFLOW_FERNET_KEY=<tự动生成>
AIRFLOW_SECRET_KEY=nexlab-airflow-secret-2026
```

**Tạo Fernet key:**

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### Bước 2: Download dữ liệu

```bash
# Download dữ liệu 2023 (mặc định)
python data/download.py

# Hoặc download cả 2022 + 2023
python data/download.py --years 2022 2023
```

**Dữ liệu sẽ được lưu vào:**
```
data/raw/
├── yellow_tripdata_2023-01.parquet
├── yellow_tripdata_2023-02.parquet
├── ...
├── yellow_tripdata_2023-12.parquet
└── taxi_zone_lookup.csv
```

### Bước 3: Khởi động infrastructure

```bash
# Build và khởi động tất cả services
docker compose up -d --build

# Kiểm tra trạng thái
docker compose ps
```

**Docker Compose sẽ khởi động 9 services:**

| Service | Port | Healthcheck |
|---|---|---|
| postgres | 5432 | pg_isready |
| minio | 9000-9001 | curl /minio/health/live |
| iceberg-rest | 8181 | — |
| spark-master | 7077, 8081 | — |
| spark-worker-1 | 8089 | — |
| trino | 8088 | curl /v1/status |
| streamlit | 8501 | curl |
| airflow-webserver | 8080 | curl /health |
| airflow-scheduler | — | — |

**Đợi services healthy:**

```bash
# Đợi tất cả services ready (khoảng 2-3 phút)
docker compose ps
```

### Bước 4: Chạy pipeline

**Cách 1: Qua Airflow UI (khuyến nghị)**

1. Mở Airflow UI: http://localhost:8080
2. Đăng nhập: `admin` / `admin`
3. Tìm DAG: `nyctlc_pipeline_dag`
4. Bật DAG (toggle ON)
5. Nhấn "Trigger DAG" để chạy

**Cách 2: Qua Airflow CLI**

```bash
# Unpause DAG
docker compose exec airflow-webserver airflow dags unpause nyctlc_pipeline_dag

# Trigger DAG
docker compose exec airflow-webserver airflow dags trigger nyctlc_pipeline_dag

# Kiểm tra status
docker compose exec airflow-webserver airflow dags list
```

**Cách 3: Chạy trực tiếp (nhanh nhất)**

```bash
# Chạy Bronze job
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse.s3.region=us-east-1 \
  --conf spark.sql.parquet.enableVectorizedReader=false \
  /opt/project/jobs/bronze/ingest_trips.py \
  --input_path /opt/project/data/raw --cob_dt 2023-12-31

# Chạy Silver jobs
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse.s3.region=us-east-1 \
  /opt/project/jobs/silver/transform_zones.py --cob_dt 2023-12-31

docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse.s3.region=us-east-1 \
  --conf spark.sql.parquet.enableVectorizedReader=false \
  /opt/project/jobs/silver/transform_trips.py --cob_dt 2023-12-31

# Chạy Gold jobs
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse.s3.region=us-east-1 \
  /opt/project/jobs/gold/mart_daily_revenue.py --cob_dt 2023-12-31

docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse.s3.region=us-east-1 \
  /opt/project/jobs/gold/mart_hourly_patterns.py --cob_dt 2023-12-31

docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse.s3.region=us-east-1 \
  /opt/project/jobs/gold/mart_zone_stats.py --cob_dt 2023-12-31

# Chạy DQ checks
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse.s3.region=us-east-1 \
  --conf spark.sql.parquet.enableVectorizedReader=false \
  /opt/project/jobs/gold/run_dq_checks.py --cob_dt 2023-12-31
```

### Bước 5: Mở dashboard

**Streamlit Dashboard:** http://localhost:8501

**Các UI khác:**
- Airflow: http://localhost:8080 (admin/admin)
- Trino: http://localhost:8088
- Spark: http://localhost:8081
- MinIO: http://localhost:9001 (minioadmin/minioadmin123)

## 4. Troubleshooting

### 4.1 Docker Compose build fails

```bash
# Clean Docker cache
docker system prune -a

# Rebuild
docker compose build --no-cache

# Retry
docker compose up -d
```

### 4.2 Spark job OOM

```bash
# Tăng memory trong docker-compose.yml
spark-worker-1:
  mem_limit: 2400m  # Tăng từ 1600m

# Hoặc giảm data volume
# Chạy từng tháng thay vì cả năm
```

### 4.3 MinIO connection refused

```bash
# Kiểm tra MinIO health
curl http://localhost:9000/minio/health/live

# Restart MinIO
docker compose restart minio mc
```

### 4.4 Trino query fails

```bash
# Kiểm tra Trino logs
docker compose logs trino | tail -20

# Kiểm tra Iceberg REST
curl http://localhost:8181/v1/config

# Restart Trino
docker compose restart trino
```

### 4.5 Dashboard shows no data

```bash
# Kiểm tra Gold tables có data không
docker compose exec spark-master /opt/spark/bin/spark-sql \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lakehouse.type=rest \
  --conf spark.sql.catalog.lakehouse.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.lakehouse.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.lakehouse.s3.path-style-access=true \
  --conf spark.sql.catalog.lakehouse.s3.region=us-east-1 \
  -e "SELECT COUNT(*) FROM lakehouse.gold.mart_daily_revenue;"
```

## 5. Monitoring

### 5.1 Service Health

```bash
# Kiểm tra tất cả services
docker compose ps

# Kiểm tra logs
docker compose logs spark-master | tail -20
docker compose logs trino | tail -20
docker compose logs airflow-webserver | tail -20
```

### 5.2 Pipeline Status

```sql
-- Kết nối PostgreSQL
psql -h localhost -U nexlab -d nexlab_airflow

-- Kiểm tra ETL flags
SELECT job_name, layer, status, cob_dt
FROM ops.flag_job_etl
WHERE cob_dt = '2023-12-31'
ORDER BY created_at;

-- Kiểm tra DQ results
SELECT check_name, status, expected_value, actual_value
FROM ops.dq_check_result
WHERE cob_dt = '2023-12-31'
ORDER BY created_at DESC;
```

### 5.3 Data Freshness

```sql
-- Kiểm tra dữ liệu mới nhất
SELECT MAX(cob_dt) as latest_date
FROM lakehouse.gold.mart_daily_revenue;
```

## 6. Backup & Recovery

### 6.1 Backup

```bash
# Backup PostgreSQL
docker exec nexlab-postgres pg_dump -U nexlab nexlab_airflow > backup.sql

# Backup MinIO data
docker exec nexlab-mc mc mirror nexlab/ backup/
```

### 6.2 Recovery

```bash
# Restore PostgreSQL
docker exec -i nexlab-postgres psql -U nexlab nexlab_airflow < backup.sql

# Full reset (nếu cần)
docker compose down -v
docker volume rm nexlab_data_platform_minio-data
docker volume rm nexlab_data_platform_postgres-data
docker compose up -d
```

## 7. Development

### 7.1 Code Structure

```
nexlab_data_platform/
├── jobs/                  # ETL jobs
│   ├── shared/           # Shared utilities
│   ├── bronze/           # Bronze layer jobs
│   ├── silver/           # Silver layer jobs
│   └── gold/             # Gold layer jobs
├── dags/                 # Airflow DAGs
├── dashboard/            # Streamlit dashboard
├── ddl/                  # Iceberg DDL
├── tests/                # Unit + integration tests
├── docs/                 # Documentation
├── docker/               # Dockerfiles + configs
└── data/                 # Data download script
```

### 7.2 Running Tests

```bash
# Unit tests
pytest tests/test_transform_trips.py -v

# Integration tests
pytest tests/test_integration.py -v

# All tests
pytest tests/ -v
```

### 7.3 Code Quality

```bash
# Lint
ruff check .

# Format
black .

# Check formatting
black --check .
```

### 7.4 CI/CD

GitHub Actions workflow (`.github/workflows/ci.yml`):

1. **Lint & Format**: ruff + black
2. **Unit Tests**: pytest
3. **Docker Build**: Validate docker-compose config + build images
