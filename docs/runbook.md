# Runbook — NYC TLC Trip Data Lakehouse

Common failure modes, diagnosis steps, and recovery procedures.

---

## 1. Spark Job OOM (Out of Memory)

**Symptoms:** Spark task fails with `java.lang.OutOfMemoryError: Java heap space`

**Diagnosis:**
```bash
docker compose logs spark-worker-1 | grep -i "oom\|OutOfMemory"
```

**Recovery:**
1. Increase executor memory in `docker-compose.yml`:
   ```yaml
   spark-worker-1:
     environment:
       SPARK_WORKER_MEMORY: 2g
   ```
2. Reduce data volume by processing fewer months at a time
3. Increase `spark.sql.shuffle.partitions` to 16 or 32

**Prevention:** Monitor Spark UI at `http://localhost:8081` for memory usage.

---

## 2. MinIO Connection Refused

**Symptoms:** Spark jobs fail with `S3Exception: Connection refused`

**Diagnosis:**
```bash
docker compose ps minio
curl http://localhost:9000/minio/health/live
```

**Recovery:**
```bash
docker compose restart minio mc
# Wait 30s for MinIO to initialize
docker compose up -d mc  # Re-create buckets
```

**Prevention:** MinIO healthcheck is configured; dependent services wait for healthy state.

---

## 3. Iceberg REST Catalog Timeout

**Symptoms:** `RESTSessionCatalog` timeout or `503 Service Unavailable`

**Diagnosis:**
```bash
curl http://localhost:8181/v1/config
docker compose logs iceberg-rest
```

**Recovery:**
```bash
docker compose restart iceberg-rest
# Wait 15s, then retry the failed Spark job
```

**Prevention:** Iceberg REST depends on MinIO; ensure MinIO is healthy first.

---

## 4. Airflow DAG Not Showing

**Symptoms:** DAG not visible in Airflow UI at `http://localhost:8080`

**Diagnosis:**
1. Check DAG folder: Admin → Configuration → `dags_folder`
2. Check logs: Admin → DAGs → `nyctlc_pipeline_dag` → Log

**Recovery:**
```bash
# Check if DAG file is in correct location
docker compose exec airflow-webserver ls /opt/project/dags/

# Trigger DAG refresh
docker compose exec airflow-webserver airflow dags list
docker compose exec airflow-webserver airflow dags unpause nyctlc_pipeline_dag
```

**Prevention:** DAGs folder is mounted as a volume; changes are reflected immediately.

---

## 5. Trino Query Fails (Catalog Not Found)

**Symptoms:** `Catalog 'lakehouse' not found` or schema lookup fails

**Diagnosis:**
```bash
docker compose logs trino | grep -i "catalog\|iceberg"
curl http://localhost:8080/v1/catalog
```

**Recovery:**
1. Verify Trino catalog config: `docker/trino/etc/catalog/lakehouse.properties`
2. Restart Trino: `docker compose restart trino`
3. Verify Iceberg REST is running: `curl http://localhost:8181/v1/config`

**Prevention:** Trino depends on iceberg-rest; Docker Compose ensures startup order.

---

## 6. Data Quality Check Failures

**Symptoms:** DQ check returns FAIL in `ops.dq_check_result`

**Diagnosis:**
```sql
-- Connect to PostgreSQL
psql -h localhost -U nexlab -d nexlab_airflow

-- Check recent DQ results
SELECT check_name, status, expected_value, actual_value, error_message
FROM ops.dq_check_result
ORDER BY run_timestamp DESC LIMIT 10;
```

**Recovery:**
1. If `not_null` fails: Check upstream data source for NULL values
2. If `unique` fails: Run deduplication on Silver table
3. If `row_count` fails: Verify Bronze ingestion completed successfully
4. If `referential` fails: Check dim_zones was loaded before fact_trips

**Prevention:** DAG enforces dependency order (zones before trips).

---

## 7. Docker Compose Build Fails

**Symptoms:** `docker compose up -d --build` fails during image build

**Diagnosis:**
```bash
docker compose build --no-cache 2>&1 | tail -50
```

**Recovery:**
1. Check internet connectivity (JAR downloads may fail)
2. Clean Docker build cache: `docker system prune -a`
3. Retry build

**Prevention:** Dockerfiles include retry logic for JAR downloads.

---

## 8. Streamlit Dashboard Shows No Data

**Symptoms:** Dashboard loads but shows "No data found" or errors

**Diagnosis:**
1. Check Trino connectivity from Streamlit container
2. Verify Gold tables have data

```bash
docker compose exec trino trino --catalog lakehouse --schema gold \
  --execute "SELECT COUNT(*) FROM mart_daily_revenue"
```

**Recovery:**
1. Run the full pipeline via Airflow
2. Verify Gold tables are populated
3. Check Streamlit environment variables (TRINO_HOST, TRINO_PORT)

---

## Emergency Recovery — Full Reset

If the system is in an unrecoverable state:

```bash
# 1. Stop everything
docker compose down -v

# 2. Remove MinIO data
docker volume rm nexlab_data_platform_minio-data

# 3. Remove PostgreSQL data
docker volume rm nexlab_data_platform_postgres-data

# 4. Re-initialize
docker compose up -d
# Wait for all services to be healthy

# 5. Re-run pipeline
python data/download.py  # If data files are missing
docker compose exec airflow-webserver airflow dags trigger nyctlc_pipeline_dag
```

---

## Monitoring Checklist

| Check | Command | Frequency |
|---|---|---|
| Service health | `docker compose ps` | Every run |
| Spark UI | `http://localhost:8081` | During runs |
| Airflow UI | `http://localhost:8080` | Daily |
| MinIO Console | `http://localhost:9001` | As needed |
| DQ Results | SQL query on `ops.dq_check_result` | After each run |
