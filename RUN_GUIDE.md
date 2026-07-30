# HƯỚNG DẪN CHẠY THỰC TẾ — From Zero to Dashboard

> **Thời gian ước tính:** 3-4 giờ (bao gồm download data ~18GB)
> **Yêu cầu:** Docker Desktop đang chạy, Python 3.10+, Git Bash hoặc PowerShell

---

## BƯỚC 0: Kiểm tra Prerequisites

```bash
# Mở terminal (Git Bash hoặc PowerShell) và chạy:

docker --version
# Cần: Docker version 27.x.x hoặc cao hơn

docker compose version
# Cần: Docker Compose version v2.x.x

python --version
# Cần: Python 3.10+

# Kiểm tra Docker Desktop đang chạy:
docker info > /dev/null 2>&1 && echo "✅ Docker is running" || echo "❌ Docker not running"
```

**Nếu Docker chưa chạy:** Mở Docker Desktop → đợi icon Docker chuyển thành steady (không có loading spinner).

---

## BƯỚC 1: Tạo .env file

```bash
cd f:\data\hoctap\de_modern_bank_duy\nexlab_data_platform

# Copy template
cp .env.example .env

# Verify nội dung (không cần sửa gì)
cat .env
```

**Nội dung .env:**
```
POSTGRES_USER=nexlab
POSTGRES_PASSWORD=nexlab_secret_2026
POSTGRES_DB=nexlab_airflow
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin123
MINIO_BUCKET=nexlab-lakehouse
AIRFLOW_FERNET_KEY=4mHKd3kfOjKqJ3rN8pLxVw2bYz7eR5tA1cG6nF0uS4o=
AIRFLOW_SECRET_KEY=nexlab-airflow-secret-2026
```

---

## BƯỚC 2: Download dữ liệu (~18GB, ~15-30 phút)

### Cách A: Dùng Python script (khuyến khích — có retry logic)

```bash
cd f:\data\hoctap\de_modern_bank_duy\nexlab_data_platform
python data/download.py
```

Script sẽ tự động:
- Tạo thư mục `data/raw/`
- Download 12 files Parquet (Yellow Taxi 2023)
- Download taxi_zone_lookup.csv
- Skip nếu file đã tồn tại (resume được)
- Retry 3 lần nếu mạng lỗi

### Cách B: Dùng curl thủ công

```bash
cd f:\data\hoctap\de_modern_bank_duy\nexlab_data_platform
mkdir -p data/raw

# Download 12 tháng
for month in 01 02 03 04 05 06 07 08 09 10 11 12; do
  echo "Downloading month $month..."
  curl -L -o "data/raw/yellow_tripdata_2023-${month}.parquet" \
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-${month}.parquet"
done

# Download zones
curl -L -o "data/raw/taxi_zone_lookup.csv" \
  "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
```

### Cách C: Dùng PowerShell (Windows)

```powershell
cd f:\data\hoctap\de_modern_bank_duy\nexlab_data_platform
New-Item -ItemType Directory -Force -Path data\raw

1..12 | ForEach-Object {
    $month = "{0:D2}" -f $_
    $url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-${month}.parquet"
    $out = "data\raw\yellow_tripdata_2023-${month}.parquet"
    Write-Host "Downloading month $month..."
    Invoke-WebRequest -Uri $url -OutFile $out
}

Invoke-WebRequest -Uri "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv" -OutFile "data\raw\taxi_zone_lookup.csv"
```

### Verify download

```bash
ls -la data/raw/
# Cần thấy: 12 files .parquet (~1.5GB mỗi file) + 1 file .csv

du -sh data/raw/
# Output: ~18G
```

---

## BƯỚC 3: Docker Compose Build (~5-10 phút)

```bash
cd f:\data\hoctap\de_modern_bank_duy\nexlab_data_platform

docker compose build
```

**What happening:**
```
Building nexlab-spark:3.5.0
  → Base: apache/spark:3.5.0
  → Downloads: iceberg-spark-runtime, iceberg-aws-bundle,
    hadoop-aws, aws-java-sdk, postgresql JARs

Building nexlab-airflow:2.10.0
  → Base: apache/airflow:2.10.0
  → Installs: Java 17, pyspark, airflow providers

Building nexlab-streamlit
  → Base: python:3.11-slim
  → Installs: streamlit, plotly, pandas, trino
```

**Nếu build lỗi:**
```bash
# Dọn cache và rebuild
docker system prune -f
docker compose build --no-cache
```

---

## BƯỚC 4: Docker Compose Up (~1 phút)

```bash
docker compose up -d
```

**Theo dõi quá trình khởi động:**
```bash
# Xem logs tất cả services (Ctrl+C để thoát)
docker compose logs -f --tail=50

# Hoặc xem status
docker compose ps
```

**Output mong đợi — tất cả services phải "Up":**
```
NAME                  STATUS          PORTS
nexlab-postgres       Up (healthy)    0.0.0.0:5432->5432/tcp
nexlab-minio          Up (healthy)    0.0.0.0:9000->9000, 0.0.0.0:9001->9001
nexlab-iceberg-rest   Up              0.0.0.0:8181->8181
nexlab-mc             Exited (0)      ← Đúng! MC tạo bucket rồi thoát
nexlab-spark-master   Up              0.0.0.0:7077->7077, 0.0.0.0:8081->8081
nexlab-spark-worker-1 Up              8082/tcp
nexlab-trino          Up              0.0.0.0:8080->8080
nexlab-streamlit      Up              0.0.0.0:8501->8501
nexlab-airflow-init   Exited (0)      ← Đúng! Init DB rồi thoát
nexlab-airflow-web    Up              0.0.0.0:8080->8080
nexlab-airflow-sched  Up              8080/tcp
```

**LƯU Ý QUAN TRỌNG:** Cả `nexlab-mc` và `nexlab-airflow-init` đều Exited (0) — đây là ĐÚNG. Chúng chỉ chạy 1 lần rồi thoát.

**Nếu có service không Up:**
```bash
# Xem logs service bị lỗi
docker compose logs <service-name>

# Restart service
docker compose restart <service-name>
```

---

## BƯỚC 5: Verify Services hoạt động (~2 phút)

### 5.1. Kiểm tra MinIO

```bash
# Health check
curl http://localhost:9000/minio/health/live
# Output: (empty = healthy)

# Kiểm tra buckets đã tạo
docker compose exec mc mc alias set local http://minio:9000 minioadmin minioadmin123
docker compose exec mc mc ls local/
# Output: [DATE] 0B nexlab-lakehouse/
```

### 5.2. Kiểm tra Iceberg REST

```bash
curl http://localhost:8181/v1/config
# Output: JSON config

curl http://localhost:8181/v1/namespaces
# Output: {"namespaces":[]}  (chưa có tables)
```

### 5.3. Kiểm tra Spark

```bash
curl -s http://localhost:8081/json/ | python -m json.tool | head -20
# Output: JSON với workers info

# Hoặc mở browser: http://localhost:8081
```

### 5.4. Kiểm tra Trino

```bash
curl http://localhost:8080/v1/catalog
# Output: [{"name":"lakehouse","connector":"iceberg",...}]
```

### 5.5. Kiểm tra PostgreSQL

```bash
docker compose exec postgres psql -U nexlab -d nexlab_airflow -c "\dt ops.*"
# Output:
#  List of relations
#  Schema |      Name       | Type  | Owner
# --------+-----------------+-------+--------
#  ops    | dq_check_result | table | nexlab
#  ops    | flag_job_etl    | table | nexlab
#  ops    | pipeline_runs   | table | nexlab
```

### 5.6. Kiểm tra Airflow

```bash
# Mở browser: http://localhost:8080
# Login: admin / admin
# Kiểm tra DAG nyctlc_pipeline_dag có trong danh sách
```

---

## BƯỚC 6: Upload data lên MinIO (~10-20 phút)

### Cách A: Dùng mc từ Docker

```bash
cd f:\data\hoctap\de_modern_bank_duy\nexlab_data_platform

# Setup mc alias
docker compose exec mc mc alias set local http://minio:9000 minioadmin minioadmin123

# Tạo thư mục raw trong MinIO
docker compose exec mc mc mkdir local/nexlab-lakehouse/raw

# Upload từng file Parquet (12 files)
for month in 01 02 03 04 05 06 07 08 09 10 11 12; do
  echo "Uploading month $month..."
  docker compose cp "data/raw/yellow_tripdata_2023-${month}.parquet" "mc:/tmp/yellow_tripdata_2023-${month}.parquet"
  docker compose exec mc mc cp "/tmp/yellow_tripdata_2023-${month}.parquet" "local/nexlab-lakehouse/raw/yellow_tripdata_2023-${month}.parquet"
  docker compose exec mc mc rm "/tmp/yellow_tripdata_2023-${month}.parquet"
  echo "  ✅ Month $month uploaded"
done

# Upload zones CSV
docker compose cp "data/raw/taxi_zone_lookup.csv" "mc:/tmp/taxi_zone_lookup.csv"
docker compose exec mc mc cp "/tmp/taxi_zone_lookup.csv" "local/nexlab-lakehouse/raw/taxi_zone_lookup.csv"
docker compose exec mc mc rm "/tmp/taxi_zone_lookup.csv"
echo "✅ Zones uploaded"
```

### Cách B: Mount data directory vào MinIO container

Nếu cách A quá chậm, có thể mount trực tiếp. Sửa `docker-compose.yml` tạm thời:

```yaml
# Thêm vào service minio:
minio:
  ...
  volumes:
    - minio-data:/data
    - ./data/raw:/data/raw:ro    # ← Thêm dòng này
```

Rồi restart MinIO:
```bash
docker compose restart minio
```

### Verify upload

```bash
docker compose exec mc mc ls local/nexlab-lakehouse/raw/
# Output: 12 Parquet files + 1 CSV
```

---

## BƯỚC 7: Tạo Iceberg Tables (DDL) (~2 phút)

```bash
cd f:\data\hoctap\de_modern_bank_duy\nexlab_data_platform

# Copy DDL script vào Spark container
docker compose cp ddl/iceberg_tables.sql spark-master:/tmp/iceberg_tables.sql

# Chạy DDL qua Spark SQL
docker compose exec spark-master /opt/spark/bin/spark-sql \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lakehouse.type=rest \
  --conf spark.sql.catalog.lakehouse.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.lakehouse.warehouse=s3a://nexlab-lakehouse/warehouse \
  --conf spark.sql.catalog.lakehouse.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.lakehouse.s3.path-style-access=true \
  --conf spark.sql.catalog.lakehouse.s3.access-key-id=minioadmin \
  --conf spark.sql.catalog.lakehouse.s3.secret-access-key=minioadmin123 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  -f /tmp/iceberg_tables.sql
```

**Output mong đợi:**
```
Time taken to execute Spark SQL statement: 0.xxx seconds
Time taken to execute Spark SQL statement: 0.xxx seconds
... (7 tables)
```

### Verify tables đã tạo

```bash
# Liệt kê tables
docker compose exec spark-master /opt/spark/bin/spark-sql \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lakehouse.type=rest \
  --conf spark.sql.catalog.lakehouse.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.lakehouse.warehouse=s3a://nexlab-lakehouse/warehouse \
  --conf spark.sql.catalog.lakehouse.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.lakehouse.s3.path-style-access=true \
  --conf spark.sql.catalog.lakehouse.s3.access-key-id=minioadmin \
  --conf spark.sql.catalog.lakehouse.s3.secret-access-key=minioadmin123 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  -e "SHOW TABLES IN lakehouse.bronze; SHOW TABLES IN lakehouse.silver; SHOW TABLES IN lakehouse.gold;"
```

**Output:**
```
bronze    yellow_trips
bronze    taxi_zones
silver    fact_trips
silver    dim_zones
gold      mart_daily_revenue
gold      mart_zone_stats
gold      mart_hourly_patterns
```

---

## BƯỚC 8: Configure Airflow Spark Connection (~1 phút)

Airflow cần知道 Spark Master ở đâu. Tạo `spark_default` connection:

```bash
# Tạo Spark connection trong Airflow
docker compose exec airflow-webserver airflow connections add spark_default \
  --conn-type spark \
  --conn-host spark://spark-master:7077 \
  --conn-extra '{"deploy-mode": "client", "spark-home": "/opt/spark"}'
```

### Verify connection

```bash
docker compose exec airflow-webserver airflow connections get spark_default
```

---

## BƯỚC 9: Trigger Pipeline (~45-70 phút)

### Cách A: qua Airflow UI (khuyến khích)

```
1. Mở browser: http://localhost:8080
2. Login: admin / admin
3. Tìm DAG: nyctlc_pipeline_dag
4. Click toggle để UNPAUSE DAG (chuyển sang màu xanh)
5. Click ▶️ "Trigger DAG" button
6. Click tab "Graph" để theo dõi
```

### Cách B: qua CLI

```bash
# Unpause DAG
docker compose exec airflow-webserver airflow dags unpause nyctlc_pipeline_dag

# Trigger
docker compose exec airflow-webserver airflow dags trigger nyctlc_pipeline_dag
```

### Theo dõi quá trình chạy

```bash
# Xem task status
docker compose exec airflow-webserver airflow tasks states-for-dag-run \
  nyctlc_pipeline_dag "manual__$(date +%Y-%m-%dT%H:%M:%S)" 2>/dev/null

# Hoặc xem Spark logs
docker compose logs -f spark-worker-1 | grep -i "task\|stage\|error"
```

### Timeline ước tính

```
T+0m    Trigger DAG
T+0-20m bronze/ingest_trips      (đọc 12 Parquet, ~180M rows)
T+20-22m silver/transform_zones  (265 rows, nhanh)
T+22-50m silver/transform_trips  (filter, hash, ~170M rows)
T+50-55m gold/daily_revenue      (parallel với 2 jobs bên dưới)
T+50-55m gold/zone_stats
T+50-55m gold/hourly_patterns
T+55-57m dq_check                (6 checks via PySpark)
T+57m   ✅ DONE!
```

---

## BƯỚC 10: Verify kết quả (~2 phút)

### 10.1. Kiểm tra DQ results

```bash
docker compose exec postgres psql -U nexlab -d nexlab_airflow -c "
  SELECT check_name, status, expected_value, actual_value
  FROM ops.dq_check_result
  ORDER BY run_timestamp DESC;
"
```

**Output mong đợi:**
```
        check_name              | status | expected_value | actual_value
--------------------------------+--------+----------------+-------------
 fact_trips_not_null_pickup     | PASS   | 0              | 0
 fact_trips_unique_trip_id      | PASS   | 0              | 0
 fact_trips_fare_range          | PASS   | 0              | 0
 fact_trips_referential_integrity| PASS   | 0              | 0
 fact_trips_row_count           | PASS   | >100000        | 170000000
 gold_daily_revenue_not_null    | PASS   | 0              | 0
```

### 10.2. Query Gold tables qua Trino

```bash
# Q1: Daily revenue
docker compose exec trino trino --catalog lakehouse --schema gold \
  --execute "SELECT trip_date, total_trips, total_revenue FROM mart_daily_revenue ORDER BY trip_date LIMIT 5;"

# Q2: Top zones
docker compose exec trino trino --catalog lakehouse --schema gold \
  --execute "SELECT zone_name, total_revenue FROM mart_zone_stats ORDER BY total_revenue DESC LIMIT 5;"

# Q3: Hourly patterns
docker compose exec trino trino --catalog lakehouse --schema gold \
  --execute "SELECT hour_of_day, total_trips FROM mart_hourly_patterns ORDER BY hour_of_day;"
```

### 10.3. Kiểm tra Streamlit Dashboard

```
Mở browser: http://localhost:8501

Kiểm tra:
  ✅ Title: "🚕 NYC TLC Trip Data Analytics"
  ✅ KPI metrics hiển thị số liệu
  ✅ Q1: Daily Revenue Trends — dual-axis chart
  ✅ Q2: Zone Revenue Performance — bar + scatter
  ✅ Q3: Hourly Demand Patterns — bar + line
  ✅ DQ Status: 6/6 PASS
```

---

## TROUBLESHOOTING

### Lỗi: Port conflict (8080)

```
Lỗi: Error: Bind for 0.0.0.0:8080 failed: port is already allocated

Fix: Đổi port Airflow trong docker-compose.yml:
  airflow-webserver:
    ports:
      - "8083:8080"    # Thay vì "8080:8080"

Rồi: docker compose up -d airflow-webserver
Access: http://localhost:8083
```

### Lỗi: Spark OOM

```
Lỗi: java.lang.OutOfMemoryError: Java heap space

Fix: Tăng memory cho Spark Worker trong docker-compose.yml:
  spark-worker-1:
    deploy:
      resources:
        limits:
          memory: 2G

Rồi: docker compose up -d spark-worker-1
```

### Lỗi: DAG không hiện trong Airflow

```
Fix:
docker compose exec airflow-webserver airflow dags list | grep nyctlc

# Nếu không thấy, kiểm tra DAGs folder:
docker compose exec airflow-webserver ls /opt/project/dags/

# Nếu file đúng location nhưng không hiện:
docker compose exec airflow-webserver airflow dags list --all | head -20
```

### Lỗi: Trino query timeout

```
Fix: Đợi Iceberg REST và MinIO fully ready:
curl http://localhost:8181/v1/config
curl http://localhost:9000/minio/health/live

Rồi restart Trino:
docker compose restart trino
```

### Lỗi: Streamlit không hiện data

```
Fix: Kiểm tra Trino connection từ Streamlit container:
docker compose exec streamlit python -c "
from trino.dbapi import connect
conn = connect(host='trino', port=8080, user='nexlab', catalog='lakehouse', schema='gold')
print(conn.cursor().execute('SHOW TABLES').fetchall())
"
```

---

## TÓM TẮT THỨ TỰ CHẠY

```bash
# 1. Setup
cd f:\data\hoctap\de_modern_bank_duy\nexlab_data_platform
cp .env.example .env

# 2. Download data (~18GB)
python data/download.py

# 3. Build Docker images
docker compose build

# 4. Start all services
docker compose up -d

# 5. Verify services running
docker compose ps

# 6. Upload data to MinIO
# (xem Bước 6 trong hướng dẫn chi tiết)

# 7. Create Iceberg tables
# (xem Bước 7 trong hướng dẫn chi tiết)

# 8. Configure Airflow connection
docker compose exec airflow-webserver airflow connections add spark_default \
  --conn-type spark \
  --conn-host spark://spark-master:7077

# 9. Trigger pipeline
docker compose exec airflow-webserver airflow dags trigger nyctlc_pipeline_dag

# 10. Verify results
docker compose exec postgres psql -U nexlab -d nexlab_airflow -c \
  "SELECT check_name, status FROM ops.dq_check_result;"

# 11. Access dashboard
# http://localhost:8501
```
