# Xử Lý Sự Cố

## 1. Spark Job OOM (Out of Memory)

**Triệu chứng:** Spark task fail với `java.lang.OutOfMemoryError: Java heap space`

**Chẩn đoán:**
```bash
docker compose logs spark-worker-1 | grep -i "oom\|OutOfMemory"
```

**Khắc phục:**
1. Tăng executor memory trong `docker-compose.yml`:
   ```yaml
   spark-worker-1:
     mem_limit: 2400m  # Tăng từ 1600m
   ```

2. Giảm data volume bằng cách xử lý ít tháng hơn:
   ```bash
   # Chỉ chạy tháng 12 thay vì cả năm
   python data/download.py --years 2023 --months 12
   ```

3. Tăng `spark.sql.shuffle.partitions`:
   ```bash
   --conf spark.sql.shuffle.partitions=16
   ```

**Phòng ngừa:** Theo dõi Spark UI tại `http://localhost:8081` để monitor memory usage.

---

## 2. MinIO Connection Refused

**Triệu chứng:** Spark jobs fail với `S3Exception: Connection refused`

**Chẩn đoán:**
```bash
docker compose ps minio
curl http://localhost:9000/minio/health/live
```

**Khắc phục:**
```bash
docker compose restart minio mc
# Đợi 30s cho MinIO khởi động
docker compose up -d mc  # Tạo lại buckets
```

**Phòng ngừa:** MinIO đã cấu hình healthcheck; dependent services đợi MinIO healthy.

---

## 3. Iceberg REST Catalog Timeout

**Triệu chứng:** `RESTSessionCatalog` timeout hoặc `503 Service Unavailable`

**Chẩn đoán:**
```bash
curl http://localhost:8181/v1/config
docker compose logs iceberg-rest
```

**Khắc phục:**
```bash
docker compose restart iceberg-rest
# Đợi 15s, sau đó retry failed Spark job
```

**Phòng ngừa:** Iceberg REST phụ thuộc MinIO; đảm bảo MinIO healthy trước.

---

## 4. Airflow DAG Không Hiển Thị

**Triệu chứng:** DAG không thấy trong Airflow UI tại `http://localhost:8080`

**Chẩn đoán:**
1. Kiểm tra DAG folder: Admin → Configuration → `dags_folder`
2. Kiểm tra logs: Admin → DAGs → `nyctlc_pipeline_dag` → Log

**Khắc phục:**
```bash
# Kiểm tra DAG file có ở đúng vị trí không
docker compose exec airflow-webserver ls /opt/project/dags/

# Trigger refresh DAG
docker compose exec airflow-webserver airflow dags list
docker compose exec airflow-webserver airflow dags unpause nyctlc_pipeline_dag
```

**Phòng ngừa:** DAGs folder được mount volume; thay đổi được phản hồi ngay lập tức.

---

## 5. Trino Query Fails (Catalog Not Found)

**Triệu chứng:** `Catalog 'lakehouse' not found` hoặc schema lookup fail

**Chẩn đoán:**
```bash
docker compose logs trino | grep -i "catalog\|iceberg"
curl http://localhost:8080/v1/catalog
```

**Khắc phục:**
1. Kiểm tra Trino catalog config: `docker/trino/etc/catalog/lakehouse.properties`
2. Restart Trino: `docker compose restart trino`
3. Kiểm tra Iceberg REST đang chạy: `curl http://localhost:8181/v1/config`

**Phòng ngừa:** Trino phụ thuộc iceberg-rest; Docker Compose đảm bảo startup order.

---

## 6. Data Quality Check Failures

**Triệu chứng:** DQ check trả về FAIL trong `ops.dq_check_result`

**Chẩn đoán:**
```sql
-- Kết nối PostgreSQL
psql -h localhost -U nexlab -d nexlab_airflow

-- Kiểm tra DQ results gần nhất
SELECT check_name, status, expected_value, actual_value, error_message
FROM ops.dq_check_result
ORDER BY created_at DESC LIMIT 10;
```

**Khắc phục:**
1. Nếu `not_null` fail: Kiểm tra upstream data source có NULL values
2. Nếu `unique` fail: Chạy deduplication trên Silver table
3. Nếu `row_count` fail: Kiểm tra Bronze ingestion đã hoàn thành
4. Nếu `referential` fail: Kiểm tra dim_zones đã load trước fact_trips

**Phòng ngừa:** DAG enforce dependency order (zones trước trips).

---

## 7. Docker Compose Build Fails

**Triệu chứng:** `docker compose up -d --build` fail khi build image

**Chẩn đoán:**
```bash
docker compose build --no-cache 2>&1 | tail -50
```

**Khắc phục:**
1. Kiểm tra kết nối internet (JAR downloads có thể fail)
2. Clean Docker build cache: `docker system prune -a`
3. Retry build

**Phòng ngừa:** Dockerfiles bao gồm retry logic cho JAR downloads.

---

## 8. Streamlit Dashboard Không Hiển Thị Data

**Triệu chứng:** Dashboard load nhưng hiển thị "No data found" hoặc errors

**Chẩn đoán:**
1. Kiểm tra Trino connectivity từ Streamlit container
2. Kiểm tra Gold tables có data không

```bash
docker compose exec trino trino --catalog lakehouse --schema gold \
  --execute "SELECT COUNT(*) FROM mart_daily_revenue"
```

**Khắc phục:**
1. Chạy full pipeline qua Airflow
2. Kiểm tra Gold tables đã được populate
3. Kiểm tra Streamlit environment variables (TRINO_HOST, TRINO_PORT)

---

## 9. Schema Mismatch Errors

**Triệu chứng:** `AnalysisException: Column not found` hoặc `Schema mismatch`

**Chẩn đoán:**
```bash
# Kiểm tra schema hiện tại
docker compose exec spark-master /opt/spark/bin/spark-sql \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lakehouse.type=rest \
  --conf spark.sql.catalog.lakehouse.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.lakehouse.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.lakehouse.s3.path-style-access=true \
  --conf spark.sql.catalog.lakehouse.s3.region=us-east-1 \
  -e "DESCRIBE TABLE lakehouse.silver.fact_trips;"
```

**Khắc phục:**
1. Kiểm tra DDL trong `ddl/iceberg_tables.sql` có khớp với ETL code
2. Nếu schema thay đổi, drop table và chạy lại pipeline
3. Sử dụng Iceberg schema evolution nếu cần thêm cột

---

## 10. Network Connection Issues

**Triệu chứng:** Services không thể kết nối với nhau

**Chẩn đoán:**
```bash
# Kiểm tra Docker network
docker network ls
docker network inspect nexlab_data_platform_nexlab_net

# Test connectivity giữa containers
docker compose exec trino ping spark-master
docker compose exec streamlit ping trino
```

**Khắc phục:**
1. Đảm bảo tất cả services đang chạy: `docker compose ps`
2. Kiểm tra service names trong code có khớp với docker-compose.yml
3. Restart network: `docker compose down && docker compose up -d`

---

## Emergency Recovery — Full Reset

Nếu hệ thống ở trạng thái không thể khôi phục:

```bash
# 1. Dừng tất cả
docker compose down -v

# 2. Xóa MinIO data
docker volume rm nexlab_data_platform_minio-data

# 3. Xóa PostgreSQL data
docker volume rm nexlab_data_platform_postgres-data

# 4. Re-initialize
docker compose up -d
# Đợi tất cả services healthy

# 5. Re-run pipeline
python data/download.py  # Nếu data files bị thiếu
docker compose exec airflow-webserver airflow dags trigger nyctlc_pipeline_dag
```

---

## Monitoring Checklist

| Check | Command | Tần suất |
|---|---|---|
| Service health | `docker compose ps` | Mỗi lần chạy |
| Spark UI | `http://localhost:8081` | Trong khi chạy |
| Airflow UI | `http://localhost:8080` | Hàng ngày |
| MinIO Console | `http://localhost:9001` | Khi cần |
| DQ Results | SQL query trên `ops.dq_check_result` | Sau mỗi lần chạy |
| PostgreSQL | `psql -h localhost -U nexlab -d nexlab_airflow` | Khi cần |
| Trino UI | `http://localhost:8088` | Khi cần |

---

## Useful Commands

```bash
# Kiểm tra trạng thái tất cả services
docker compose ps

# Xem logs của service
docker compose logs <service-name> | tail -50

# Restart service
docker compose restart <service-name>

# Vào container shell
docker compose exec <service-name> bash

# Chạy Spark SQL
docker compose exec spark-master /opt/spark/bin/spark-sql \
  --master spark://spark-master:7077 \
  --conf spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lakehouse.type=rest \
  --conf spark.sql.catalog.lakehouse.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.lakehouse.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.lakehouse.s3.path-style-access=true \
  --conf spark.sql.catalog.lakehouse.s3.region=us-east-1

# Chạy Trino query
docker compose exec trino trino --catalog lakehouse --schema gold \
  --execute "SELECT COUNT(*) FROM mart_daily_revenue"

# Chạy PostgreSQL query
docker exec nexlab-postgres psql -U nexlab -d nexlab_airflow \
  -c "SELECT * FROM ops.dq_check_result;"
```
