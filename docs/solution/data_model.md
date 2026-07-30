# Mô Hình Dữ Liệu

## 1. Tổng quan

Mô hình dữ liệu theo kiến trúc **Medallion Architecture** với 3 lớp:

```
┌─────────────────────────────────────────────────────────────────┐
│  BRONZE (Raw)        │  SILVER (Cleansed)    │  GOLD (Marts)   │
│                      │                        │                  │
│  yellow_trips ──────▶│  fact_trips ──────────▶│  daily_revenue  │
│  (78M rows)          │  (74M rows)           │  (747 rows)     │
│                      │                        │                  │
│  taxi_zones ────────▶│  dim_zones ──────────▶│  hourly_patterns│
│  (265 rows)          │  (265 rows)           │  (17,610 rows)  │
│                      │                        │                  │
│                      │                        │  zone_stats     │
│                      │                        │  (6,328 rows)   │
└─────────────────────────────────────────────────────────────────┘
```

## 2. Star Schema

```
                    dim_zones
                   (zone_id PK)
                        │
    ┌───────────────────┼───────────────────┐
    │                   │                   │
    ▼                   ▼                   ▼
fact_trips         fact_trips          fact_trips
(pickup_zone_id FK) (dropoff_zone_id FK)
    │
    ├──▶ gold.mart_daily_revenue
    ├──▶ gold.mart_hourly_patterns
    └──▶ gold.mart_zone_stats
```

## 3. Chi tiết các bảng

### 3.1 BRONZE Layer

#### `bronze.yellow_trips`

Bảng raw data, append-only, partitioned by month.

```sql
CREATE TABLE lakehouse.bronze.yellow_trips (
    vendor_id              INT,
    tpep_pickup_datetime   TIMESTAMP,
    tpep_dropoff_datetime  TIMESTAMP,
    passenger_count        INT,
    trip_distance          DOUBLE,
    ratecode_id            INT,
    store_and_fwd_flag     STRING,
    pickup_location_id     INT,
    dropoff_location_id    INT,
    payment_type           INT,
    fare_amount            DOUBLE,
    extra                  DOUBLE,
    mta_tax                DOUBLE,
    tip_amount             DOUBLE,
    tolls_amount           DOUBLE,
    improvement_surcharge  DOUBLE,
    total_amount           DOUBLE,
    congestion_surcharge   DOUBLE,
    airport_fee            DOUBLE,
    _source_file           STRING,
    _ingested_at           TIMESTAMP,
    cob_dt                 DATE
)
USING iceberg
PARTITIONED BY (MONTH(cob_dt));
```

**Thuộc tính:**
- Records: ~78 triệu rows
- Partition: theo tháng (MONTH(cob_dt))
- Strategy: Append (createOrReplace lần đầu)

#### `bronze.taxi_zones`

Bảng dimension taxi zones, 265 rows.

```sql
CREATE TABLE lakehouse.bronze.taxi_zones (
    LocationID    INT,
    Borough       STRING,
    Zone          STRING,
    service_zone  STRING
)
USING iceberg;
```

### 3.2 SILVER Layer

#### `silver.fact_trips`

Bảng fact cleansed, 1 row = 1 trip.

```sql
CREATE TABLE lakehouse.silver.fact_trips (
    trip_id                STRING,        -- SHA-256 hash
    pickup_zone_id         INT,
    dropoff_zone_id        INT,
    pickup_datetime        TIMESTAMP,
    dropoff_datetime       TIMESTAMP,
    trip_duration_min      DOUBLE,
    trip_distance_miles    DOUBLE,
    passenger_count        INT,
    fare_amount            DOUBLE,
    total_amount           DOUBLE,
    payment_type           INT,
    tip_amount             DOUBLE,
    tolls_amount           DOUBLE,
    improvement_surcharge  DOUBLE,
    congestion_surcharge   DOUBLE,
    airport_fee            DOUBLE,
    cob_dt                 DATE
)
USING iceberg
PARTITIONED BY (cob_dt);
```

**Transformations từ Bronze:**
1. **Surrogate key**: `SHA-256(trip_id + pickup_datetime)` → `trip_id` (STRING)
2. **Filter**: `fare_amount > 0 AND passenger_count > 0`
3. **Dedup**: Loại bỏ duplicate trips
4. **Rename**: `pickup_location_id` → `pickup_zone_id`
5. **Duration**: `(dropoff - pickup) / 60` → `trip_duration_min`
6. **Type casting**: LongType cho ID columns

#### `silver.dim_zones`

Bảng dimension zones, SCD Type 1.

```sql
CREATE TABLE lakehouse.silver.dim_zones (
    zone_id       INT,
    zone_name     STRING,
    borough       STRING,
    effective_from TIMESTAMP,
    effective_to   TIMESTAMP,
    is_current     BOOLEAN
)
USING iceberg;
```

**Transformations từ Bronze:**
1. Rename `LocationID` → `zone_id`
2. Add SCD metadata: `effective_from`, `effective_to`, `is_current`
3. Full refresh (overwrite)

### 3.3 GOLD Layer

#### `gold.mart_daily_revenue`

Bảng aggregation doanh thu hàng ngày.

```sql
CREATE TABLE lakehouse.gold.mart_daily_revenue (
    trip_date             DATE,
    total_trips           BIGINT,
    total_revenue         DOUBLE,
    avg_fare              DOUBLE,
    avg_tip               DOUBLE,
    avg_trip_distance     DOUBLE,
    avg_trip_duration_min DOUBLE,
    unique_pickup_zones   INT,
    cob_dt                DATE
)
USING iceberg
PARTITIONED BY (cob_dt);
```

**Aggregation từ fact_trips:**
```sql
GROUP BY pickup_datetime::date
```

#### `gold.mart_hourly_patterns`

Bảng phân tích nhu cầu theo giờ.

```sql
CREATE TABLE lakehouse.gold.mart_hourly_patterns (
    trip_date             DATE,
    hour_of_day           INT,
    total_trips           BIGINT,
    avg_fare              DOUBLE,
    avg_passengers        DOUBLE,
    peak_zone_pickup      INT,
    cob_dt                DATE
)
USING iceberg
PARTITIONED BY (cob_dt);
```

**Aggregation từ fact_trips:**
```sql
GROUP BY pickup_datetime::date, HOUR(pickup_datetime)
```

#### `gold.mart_zone_stats`

Bảng thống kê theo khu vực và tháng.

```sql
CREATE TABLE lakehouse.gold.mart_zone_stats (
    zone_id               INT,
    zone_name             STRING,
    borough               STRING,
    stat_month            STRING,
    total_pickups         BIGINT,
    total_revenue         DOUBLE,
    avg_fare              DOUBLE,
    unique_dropoff_zones  INT,
    cob_dt                DATE
)
USING iceberg
PARTITIONED BY (cob_dt);
```

**Aggregation từ fact_trips JOIN dim_zones:**
```sql
GROUP BY zone_id, zone_name, borough, DATE_FORMAT(pickup_datetime, 'yyyy-MM')
```

## 4. Data Lineage

```
NYC TLC Parquet Files (2022 + 2023)
    │
    ▼
bronze.yellow_trips
    │
    ├──▶ silver.fact_trips
    │        │
    │        ├──▶ gold.mart_daily_revenue
    │        ├──▶ gold.mart_hourly_patterns
    │        └──▶ gold.mart_zone_stats (JOIN dim_zones)
    │
    └──▶ silver.dim_zones
             │
             └──▶ gold.mart_zone_stats
```

## 5. Partitioning Strategy

| Bảng | Partition Key | Strategy |
|---|---|---|
| bronze.yellow_trips | `MONTH(cob_dt)` | Monthly partitioning |
| silver.fact_trips | `cob_dt` | Daily partitioning |
| gold.mart_daily_revenue | `cob_dt` | Daily partitioning |
| gold.mart_hourly_patterns | `cob_dt` | Daily partitioning |
| gold.mart_zone_stats | `cob_dt` | Daily partitioning |

**Lý do:**
- Bronze: Dữ liệu thô partition theo tháng (12 partitions/năm)
- Silver/Gold: Query theo ngày nên partition theo ngày
- `overwritePartitions`: Chỉ重写 partition đang xử lý, không重写 toàn bộ

## 6. Schema Evolution

| Thay đổi | Cách xử lý |
|---|---|
| Thêm cột | Iceberg hỗ trợ add column |
| Đổi tên cột | Iceberg rename column |
| Đổi kiểu dữ liệu | Iceberg type promotion |
| Xóa cột | Iceberg drop column |

**Ví dụ:** Khi thêm `congestion_surcharge` vào Bronze, chỉ cần `ALTER TABLE ADD COLUMN` — dữ liệu cũ tự động có giá trị NULL cho cột mới.

## 7. Indexing

Iceberg tự động quản lý indexing:

- **Parquet statistics**: Min/max values per column chunk
- **Bloom filters**: Cho equality searches
- **Partition pruning**: Tự động loại partition không cần thiết

Không cần index thủ công — Iceberg tối ưu query planning tự động.
