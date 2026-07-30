# Pipeline ETL — Chi Tiết

## 1. Tổng quan Pipeline

```
nyctlc_pipeline_dag
│
├─── BRONZE ─────────────────────────────────────────────┐
│    └── bronze_ingest_trips                    ✅       │
│                                                        │
├─── SILVER ─────────────────────────────────────────────┤
│    ├── silver_transform_zones                  ✅       │
│    └── silver_transform_trips                  ✅       │
│                                                        │
├─── GOLD ───────────────────────────────────────────────┤
│    ├── gold_daily_revenue                      ✅       │
│    ├── gold_hourly_patterns                    ✅       │
│    └── gold_zone_stats                         ✅       │
│                                                        │
└─── DATA QUALITY ───────────────────────────────────────┘
     └── run_dq_checks                           ✅
```

## 2. DAG Configuration

```python
with DAG(
    dag_id="nyctlc_pipeline_dag",
    default_args={
        "owner": "data-engineer",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule_interval=None,  # Manual trigger only
    start_date=datetime(2023, 12, 1),
    catchup=False,
    tags=["nyc-tlc", "lakehouse"],
) as dag:
```

**Tính năng:**
- **Manual trigger**: Không chạy tự động, chỉ chạy khi được trigger
- **Retry**: 2 lần retry, mỗi lần cách nhau 5 phút
- **No catchup**: Không chạy bù cho các ngày cũ
- **Tags**: Dễ dàng filter trong Airflow UI

## 3. Chi tiết từng Task

### 3.1 BRONZE: `bronze_ingest_trips`

**Script:** `jobs/bronze/ingest_trips.py`

**Input:**
- `data/raw/yellow_tripdata_*.parquet` (24 files)
- `data/raw/taxi_zone_lookup.csv`

**Output:**
- `lakehouse.bronze.yellow_trips` (~78M rows)
- `lakehouse.bronze.taxi_zones` (265 rows)

**Logic:**
```python
# 1. Đọc từng file Parquet riêng (tránh lỗi INT32/INT64 mixed schema)
file_list = sorted(glob.glob(os.path.join(input_path, "*.parquet")))
dfs = []
for f in file_list:
    df = spark.read.parquet(f)
    available = [c for c in TRIP_COLUMNS if c in df.columns]
    dfs.append(df.select(*available))

# 2. Union tất cả files
raw_df = dfs[0]
for df in dfs[1:]:
    raw_df = raw_df.unionByName(df, allowMissingColumns=True)

# 3. Type casting
type_map = {
    "vendor_id": LongType(),
    "passenger_count": LongType(),
    "ratecode_id": LongType(),
    "pickup_location_id": LongType(),
    "dropoff_location_id": LongType(),
    "payment_type": LongType(),
    # ... all other columns
}
for col_name, col_type in type_map.items():
    enriched_df = enriched_df.withColumn(col_name, F.col(col_name).cast(col_type))

# 4. Metadata columns
enriched_df = enriched_df.withColumn("_source_file", F.input_file_name())
enriched_df = enriched_df.withColumn("_ingested_at", F.current_timestamp())
enriched_df = enriched_df.withColumn("cob_dt", F.lit(cob_dt).cast("date"))

# 5. Write to Iceberg
try:
    spark.sql(f"DESCRIBE TABLE {BRONZE_TABLE}")
    enriched_df.writeTo(BRONZE_TABLE).append()
except Exception:
    enriched_df.writeTo(BRONZE_TABLE).createOrReplace()
```

**Xử lý lỗi:**
- Mỗi file Parquet được đọc riêng để tránh schema conflict
- `unionByName(allowMissingColumns=True)` xử lý missing columns
- `createOrReplace` fallback cho lần chạy đầu tiên

### 3.2 SILVER: `silver_transform_zones`

**Script:** `jobs/silver/transform_zones.py`

**Input:** `lakehouse.bronze.taxi_zones`

**Output:** `lakehouse.silver.dim_zones`

**Logic:**
```python
# 1. Đọc Bronze
zone_df = spark.table("lakehouse.bronze.taxi_zones")

# 2. Rename columns
zone_df = zone_df.withColumnRenamed("LocationID", "zone_id")
zone_df = zone_df.withColumnRenamed("Zone", "zone_name")

# 3. SCD Type 1 metadata
zone_df = zone_df.withColumn("effective_from", F.current_timestamp())
zone_df = zone_df.withColumn("effective_to", F.lit("9999-12-31").cast("timestamp"))
zone_df = zone_df.withColumn("is_current", F.lit(True))

# 4. Write (full refresh)
zone_df.writeTo(SILVER_DIM_ZONES).overwritePartitions()
```

### 3.3 SILVER: `silver_transform_trips`

**Script:** `jobs/silver/transform_trips.py`

**Input:** `lakehouse.bronze.yellow_trips`

**Output:** `lakehouse.silver.fact_trips`

**Logic:**
```python
# 1. Đọc Bronze
trips_df = spark.table("lakehouse.bronze.yellow_trips")

# 2. Surrogate key (SHA-256)
trips_df = trips_df.withColumn(
    "trip_id",
    F.sha2(F.concat(F.col("pickup_location_id"), F.col("tpep_pickup_datetime")), 256)
)

# 3. Rename columns
trips_df = trips_df.withColumnRenamed("pickup_location_id", "pickup_zone_id")
trips_df = trips_df.withColumnRenamed("dropoff_location_id", "dropoff_zone_id")
trips_df = trips_df.withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
trips_df = trips_df.withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")

# 4. Trip duration
trips_df = trips_df.withColumn(
    "trip_duration_min",
    (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60.0
)

# 5. Data quality filter
trips_df = trips_df.filter(
    (F.col("fare_amount") > 0) &
    (F.col("passenger_count") > 0) &
    (F.col("trip_duration_min") > 0)
)

# 6. Select columns
trips_df = trips_df.select(
    "trip_id", "pickup_zone_id", "dropoff_zone_id",
    "pickup_datetime", "dropoff_datetime", "trip_duration_min",
    "trip_distance", "passenger_count", "fare_amount",
    "total_amount", "payment_type", "tip_amount",
    "tolls_amount", "improvement_surcharge", "congestion_surcharge",
    "airport_fee", "cob_dt"
)

# 7. Write (overwrite partitions)
trips_df.writeTo(SILVER_FACT_TRIPS).overwritePartitions()
```

### 3.4 GOLD: `gold_daily_revenue`

**Script:** `jobs/gold/mart_daily_revenue.py`

**Input:** `lakehouse.silver.fact_trips`

**Output:** `lakehouse.gold.mart_daily_revenue`

**Logic:**
```python
# Aggregation theo ngày
daily_df = trips_df.groupBy(F.col("pickup_datetime").cast("date").alias("trip_date")).agg(
    F.count("*").alias("total_trips"),
    F.sum("total_amount").alias("total_revenue"),
    F.avg("fare_amount").alias("avg_fare"),
    F.avg("tip_amount").alias("avg_tip"),
    F.avg("trip_distance").alias("avg_trip_distance"),
    F.avg("trip_duration_min").alias("avg_trip_duration_min"),
    F.countDistinct("pickup_zone_id").alias("unique_pickup_zones"),
)
daily_df = daily_df.withColumn("cob_dt", F.lit(cob_dt).cast("date"))
```

### 3.5 GOLD: `gold_hourly_patterns`

**Script:** `jobs/gold/mart_hourly_patterns.py`

**Input:** `lakehouse.silver.fact_trips`

**Output:** `lakehouse.gold.mart_hourly_patterns`

**Logic:**
```python
# Aggregation theo giờ
hourly_df = trips_df.groupBy(
    F.col("pickup_datetime").cast("date").alias("trip_date"),
    F.hour("pickup_datetime").alias("hour_of_day")
).agg(
    F.count("*").alias("total_trips"),
    F.avg("fare_amount").alias("avg_fare"),
    F.avg("passenger_count").alias("avg_passengers"),
    F.first("pickup_zone_id").alias("peak_zone_pickup"),
)
```

### 3.6 GOLD: `gold_zone_stats`

**Script:** `jobs/gold/mart_zone_stats.py`

**Input:** `lakehouse.silver.fact_trips` + `lakehouse.silver.dim_zones`

**Output:** `lakehouse.gold.mart_zone_stats`

**Logic:**
```python
# JOIN fact_trips với dim_zones
joined_df = trips_df.join(zones_df, trips_df.pickup_zone_id == zones_df.zone_id, "left")

# Aggregation theo zone và tháng
zone_stats_df = joined_df.groupBy("zone_id", "zone_name", "borough", "stat_month").agg(
    F.count("*").alias("total_pickups"),
    F.sum("fare_amount").alias("total_revenue"),
    F.avg("fare_amount").alias("avg_fare"),
    F.countDistinct("dropoff_zone_id").alias("unique_dropoff_zones"),
)
```

### 3.7 DATA QUALITY: `run_dq_checks`

**Script:** `jobs/gold/run_dq_checks.py`

**Input:** Tất cả Silver + Gold tables

**Output:** Kết quả ghi vào `ops.dq_check_result`

**Logic:**
```python
# Chạy 18 checks
checks = [
    # Silver checks
    ("not_null_trip_id", "silver.fact_trips", "not_null"),
    ("not_null_pickup_datetime", "silver.fact_trips", "not_null"),
    ("uniqueness_trip_id", "silver.fact_trips", "uniqueness"),
    ("row_count_fact_trips", "silver.fact_trips", "row_count"),
    ("range_fare_amount", "silver.fact_trips", "range"),
    ("range_tip_amount", "silver.fact_trips", "range"),
    # Gold checks
    ("not_null_trip_date", "gold.mart_daily_revenue", "not_null"),
    # ... và nhiều checks khác
]

for check in checks:
    result = spark.sql(f"SELECT COUNT(*) FROM {table} WHERE {condition}")
    status = "PASS" if result == expected else "FAIL"
    save_to_postgresql(check_name, status, expected, actual)
```

## 4. Idempotency Strategy

| Layer | Strategy | Behavior on Re-run |
|---|---|---|
| Bronze | Append | New records appended, duplicates have same surrogate key |
| Silver | overwritePartitions | Entire partition overwritten with latest transformation |
| Gold | overwritePartitions | Entire partition recalculated and overwritten |

**Lý do:**
- **Bronze**: Append để không mất dữ liệu cũ
- **Silver/Gold**: Overwrite partition để đảm bảo dữ liệu mới nhất
- **Partition key**: `cob_dt` — chỉ重 partition đang xử lý

## 5. Failure Handling

### 5.1 Retry Strategy

```python
default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}
```

- **Retry count**: 2 lần
- **Retry delay**: 5 phút giữa mỗi lần retry
- **Alerting**: Airflow email on failure (configurable)

### 5.2 Flag Tracking

```sql
-- ETL flag status
INSERT INTO ops.flag_job_etl (job_name, layer, status, cob_dt)
VALUES ('bronze_ingest_trips', 'bronze', 'R', '2023-12-31');
-- R = Running, S = Success, F = Failed
```

**Flow:**
1. Job start → Insert flag `R` (Running)
2. Job success → Update flag `S` (Success)
3. Job failure → Update flag `F` (Failed)

### 5.3 DQ Quarantine

```sql
-- DQ result logging
INSERT INTO ops.dq_check_result (check_name, table_name, status, ...)
VALUES ('uniqueness_trip_id', 'silver.fact_trips', 'FAIL', ...);
```

**Behavior:**
- DQ checks luôn chạy (dù check fail)
- Kết quả ghi vào PostgreSQL
- Dashboard hiển thị PASS/FAIL summary

## 6. Performance

### 6.1 Current Performance

| Task | Duration | Records |
|---|---|---|
| bronze_ingest_trips | ~13 phút | 78M rows |
| silver_transform_zones | ~1 phút | 265 rows |
| silver_transform_trips | ~8 phút | 74M rows |
| gold_daily_revenue | ~1 phút | 747 rows |
| gold_hourly_patterns | ~1 phút | 17,610 rows |
| gold_zone_stats | ~1 phút | 6,328 rows |
| run_dq_checks | ~2 phút | 18 checks |
| **TOTAL** | **~27 phút** | **152M rows** |

### 6.2 Optimization Opportunities

| Optimization | Impact | Difficulty |
|---|---|---|
| Increase Spark workers (1 → 4) | 3x faster | Easy |
| Increase shuffle partitions (8 → 32) | 2x faster | Easy |
| Use broadcast join for dim_zones | 10% faster | Easy |
| Implement MERGE for incremental | 5x faster for Silver | Medium |
| Add Spark caching for hot tables | 20% faster | Medium |
