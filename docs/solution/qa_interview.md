# 🎤 Câu Hỏi Phỏng Vấn — Mentor Q&A

> Danh sách câu hỏi và trả lời mô phỏng buổi phỏng vấn hướng dẫn (mentoring session)
> NYC TLC Trip Data Lakehouse — Nexlab Data Engineer Entrance Test

---

## Mục Lục

### Kiến thức nền tảng (Fundamentals)
1. [Data Format — Parquet vs CSV](#1-tại-sao-sử-dụng-parquet-thay-vì-csv)
2. [Columnar Storage & OLAP](#2-tại-sao-columnar-là-tối-ưu-cho-olap)
3. [Spark vs Pandas vs Polars](#3-spark-vs-pandas-vs-polars)
4. [Slowly Changing Dimension (SCD)](#4-slowly-changing-dimension-scd)
5. [Incremental Processing](#5-xử-lý-dữ-liệu-mới增量增量)
6. [Schema Evolution](#6-schema-evolution)
7. [Medallion Architecture](#7-medallion-architecture)
8. [Fact vs Dimension](#8-fact-vs-dimension)
9. [Visualization & Business Questions](#9-visualization--business-questions)

### Kiến trúc & Dịch vụ (Architecture & Services)
10. [Apache Iceberg — Table Format cho Data Lake](#14-apache-iceberg--table-format-cho-data-lake)
11. [Iceberg REST Catalog](#15-iceberg-rest-catalog)
12. [MinIO — Object Storage (S3-compatible)](#16-minio--object-storage-s3-compatible)
13. [Apache Spark — Distributed Processing](#17-apache-spark--distributed-processing)
14. [Apache Trino — OLAP Query Engine](#18-apache-trino--olap-query-engine)
15. [PostgreSQL — Metadata Store](#19-postgresql--metadata-store)
16. [Docker Compose — Service Orchestration](#20-docker-compose--service-orchestration)
17. [Streamlit Dashboard](#21-streamlit-dashboard)

### Pipeline & Operations
18. [Airflow & Orchestration](#10-airflow--orchestration)
19. [CI/CD Pipeline](#11-cicd-pipeline)
20. [Testing & Data Quality](#12-testing--data-quality)
21. [Structured Logging với structlog](#22-structured-logging-với-structlog)
22. [ETL Flag Tracking & Idempotency](#23-etl-flag-tracking--idempotency)
23. [Partitioning Strategy](#24-partitioning-strategy)
24. [Câu Hỏi Liên Quan Dự Án](#13-câu-hỏi-liên-quan-dự-án)

---

## 1. Tại sao sử dụng Parquet thay vì CSV?

### Câu hỏi

> "Tại sao dùng Parquet mà không dùng CSV? CSV đơn giản hơn mà, tại sao phải phức tạp hóa?"

### Trả lời

**CSV có nhiều vấn đề nghiêm trọng cho hệ thống data platform:**

| Vấn đề | CSV | Parquet |
|--------|-----|---------|
| **Schema** | Không có schema — phải infer mỗi lần đọc | Schema embedded trong file |
| **Data types** | Mọi thứ đều là string, phải cast thủ công | Native types (INT, DOUBLE, TIMESTAMP, ARRAY, MAP) |
| **Size** | ~24GB cho 78M rows | ~4GB (nén 6x) |
| **Read performance** | Phải đọc toàn bộ file | Column projection — chỉ đọc cột cần |
| **Write** | Append tự do, dễ bị duplicate | Transactional writes |
| **Mixed types** | Báo lỗi hoặc infer sai (PyArrow cần handle) | Bắt buộc đúng schema |

**Ví dụ thực tế trong dự án:**

```python
# CSV: Phải infer schema mỗi lần đọc — chậm và không deterministic
df = spark.read.csv("trips.csv", header=True, inferSchema=True)
# inferSchema=True: Spark phải đọc TOÀN BỘ dữ liệu để check types → rất chậm

# Parquet: Schema embedded, read nhanh
df = spark.read.parquet("trips.parquet")
# Spark đọc metadata trước, chỉ load columns cần thiết
```

**Ngoài ra, NYC TLC công bố dữ liệu dạng Parquet:**
- File `yellow_tripdata_2023-01.parquet` đã có sẵn schema chuẩn
- Nếu dùng CSV phải handle NULL values, encoding issues, mixed types
- Parquet hỗ trợ predicate pushdown khi query qua Trino

**Kết luận:** Parquet không "phức tạp hơn" — nó đơn giản hơn ở layer đọc vì schema đã được xác định trước. CSV phù hợp cho data entry thủ công, không phù hợp cho hệ thống phân tích.

---

## 2. Tại sao Columnar lại tối ưu cho OLAP?

### Câu hỏi

> "Tại sao columnar storage lại tối ưu cho OLAP? Row-based kêu gì không?"

### Trả lời

**OLAP = Online Analytical Processing — query phân tích trên nhiều rows, ít columns.**

Ví dụ query typical:
```sql
SELECT pickup_zone_id, AVG(total_amount)
FROM fact_trips
WHERE trip_date BETWEEN '2023-01-01' AND '2023-03-31'
GROUP BY pickup_zone_id;
```

**Row-based (OLTP):**
```
Row 1: [1, 2, 2023-01-01 08:30, 2023-01-01 08:45, 142, 68, 2, 3.2, 15.5, 2.0, 19.5, 1, 15.0]
Row 2: [1, 2, 2023-01-01 09:10, 2023-01-01 09:25, 142, 79, 1, 5.1, 22.0, 4.5, 28.5, 2, 15.0]
...
→ Phải đọc TOÀN BỘ mỗi row để lấy 2 columns (pickup_zone_id, total_amount)
→ Đọc 13 columns × 78M rows = ~1 tỷ values
```

**Column-based (OLAP):**
```
pickup_zone_id: [142, 142, 79, 237, 132, ...]  ← Chỉ đọc cột này
total_amount:   [19.5, 28.5, 14.0, 45.2, ...]  ← Và cột này
→ Đọc 2 columns × 78M rows = ~156M values (giảm ~85%)
```

**Columnar advantages cụ thể:**

| Feature | Giải thích | Impact |
|---------|-----------|--------|
| **Column projection** | Chỉ đọc cột cần query | Giảm I/O 50-90% |
| **Better compression** | Cùng type → nén tốt hơn (RLE, dictionary encoding) | File size giảm 6-10x |
| **Predicate pushdown** | Đọc metadata trước, skip blocks không match | Tránh scan toàn bộ |
| **Vectorized execution** | SIMD operations trên contiguous array | CPU cache-friendly |

**Trong dự án:**
- Gold layer queries chỉ cần 3-4 columns trên 74M rows
- Columnar storage giúp query chạy nhanh hơn 5-10x so với row-based
- Trino leverages columnar format qua Iceberg connector

---

## 3. Spark vs Pandas vs Polars

### Câu hỏi

> "Nếu dữ liệu chỉ có 1GB, tại sao dùng Spark mà không dùng Pandas hay Polars?"

### Trả lời

**Trường hợp 1GB:**

| Library | Memory | Parallel | Suitable |
|---------|--------|----------|----------|
| **Pandas** | 1 core, load toàn bộ vào RAM | ❌ Single-threaded | ✅ Nếu < 8GB RAM |
| **Polars** | Lazy evaluation, multi-threaded | ✅ Multi-core | ✅ Nếu < 16GB RAM |
| **Spark** | Distributed, spill to disk | ✅ Multi-node | ✅ Bất kỳ kích thước nào |

**Trong dự án, dữ liệu KHÔNG phải 1GB:**
- **78M rows** raw → khoảng **10-24GB** on disk (CSV/Parquet)
- Khi load vào memory: Pandas cần ~40-80GB RAM (không đủ trên 1 máy)
- Spark worker có 16GB executor memory + spill to disk → xử lý được

**Tại sao chọn Spark cho dự án này:**

```
Dữ liệu: 78M rows
         ↓
┌─────────────────────────────────────────┐
│ Pandas: 40-80GB RAM → CRASH            │
│ Polars: 16-32GB RAM → Có thể được       │
│ Spark: 1 worker × 16GB → Xử lý OK      │
│ Spark: 4 workers × 16GB → Nhanh 4x     │
└─────────────────────────────────────────┘
```

**Tuy nhiên, nếu chỉ xử lý 1GB:**
- **Dùng Pandas** nếu đơn giản, single machine
- **Dùng Polars** nếu cần nhanh hơn Pandas 10x
- **Dùng Spark** nếu cần scale sau này, hoặc integrate với Iceberg/S3

**Spark advantages trong dự án:**
- **Native Iceberg integration** — write directly to Iceberg tables
- **Partition management** — overwritePartitions, partition pruning
- **Fault tolerance** — Spark tự recover nếu executor crash
- **Lazy evaluation** — tối ưu query plan trước khi chạy
- **Integration với Airflow** — SparkSubmitOperator

**Kết luận:** Với 78M rows (~24GB), Spark là lựa chọn đúng. Nếu chỉ 1GB, Pandas/Polars sẽ nhanh hơn vì không có overhead distributed computing.

---

## 4. Slowly Changing Dimension (SCD)

### Câu hỏi

> "SCD là gì? Tại sao dùng SCD Type 1 cho dim_zones?"

### Trả lời

**SCD = Slowly Changing Dimension** — cách xử lý khi dữ liệu dimension thay đổi theo thời gian.

**Ví dụ thực tế:**
```
Zone 142: "JFK Airport" năm 2023
→ Nếu NYC đổi tên zone 142 thành "JFK International" năm 2024,
  làm sao giữ lịch sử?

SCD Type 0: Ghi đè, không giữ lịch sử
SCD Type 1: Ghi đè + metadata (effective_from/to)    ← DỰ ÁN DÙNG LOẠI NÀY
SCD Type 2: Giữ TOÀN BỘ history (duplicate rows)
SCD Type 3: Giữ 1 version trước
```

**Trong dự án — dim_zones SCD Type 1:**

```sql
-- Zone 142 khi mới ingest
| zone_id | zone_name    | effective_from       | effective_to | is_current |
|---------|-------------|---------------------|-------------|-----------|
| 142     | JFK Airport | 2023-01-01 00:00:00 | NULL        | TRUE      |

-- Zone 142 khi data mới cập nhật (nếu tên thay đổi)
| zone_id | zone_name        | effective_from       | effective_to         | is_current |
|---------|-----------------|---------------------|---------------------|-----------|
| 142     | JFK Airport     | 2023-01-01 00:00:00 | 2024-06-01 00:00:00 | FALSE     |
| 142     | JFK International| 2024-06-01 00:00:00 | NULL                | TRUE      |
```

**Code trong transform_zones.py:**
```python
# Full refresh — mỗi lần chạy tạo mới toàn bộ
# is_current = TRUE cho tất cả rows mới
# effective_from = NOW(), effective_to = NULL
# Rows cũ sẽ có effective_to = NOW()
```

**Tại sao chọn SCD Type 1:**
- Zone data ít thay đổi (265 zones, tĩnh)
- Không cần query history zones
- Đơn giản, không duplicate rows
- Full refresh nhanh (265 rows)

**Khi nào dùng SCD Type 2:**
- Khi cần query "zone name tại thời điểm trip xảy ra"
- Khi cần audit trail
- Khi zone data thay đổi thường xuyên

---

## 5. Incremental Processing (Xử lý dữ liệu mới)

### Câu hỏi

> "Sau khi xử lý hết dữ liệu, nếu có thêm dữ liệu mới từ nguồn, pipeline sẽ xử lý thế nào để tránh chạy lại toàn bộ?"

### Trả lời

**Pipeline hiện tại sử dụng 3 cơ chế incremental:**

### 5.1 Partition-based Incremental

```python
# Bronze: Append only — không bao giờ overwrite
df.write.format("iceberg").mode("append").saveAsTable("bronze.yellow_trips")

# Silver/Gold: overwritePartitions — chỉ overwrite partition cụ thể
df.write.format("iceberg").mode("overwrite") \
  .option("overwriteExpressions", "cob_dt = '2023-12-31'") \
  .saveAsTable("silver.fact_trips")
```

**Khi data mới tháng 01/2024 đến:**
```
1. download.py: Tải file yellow_tripdata_2024-01.parquet
2. Bronze: Append vào partition cob_dt = '2024-01-31'
3. Silver: Overwrite partition cob_dt = '2024-01-31'
4. Gold: Overwrite partitions liên quan
```

→ **Chỉ xử lý partition mới, không touch partitions cũ**

### 5.2 File-level Tracking

```python
# Bronze job track哪些 files đã ingest
# Nếu file đã có trong bronze → skip
# Nếu file mới → append
```

### 5.3 ETL Flag Tracking

```sql
-- PostgreSQL: ops.flag_job_etl
-- Theo dõi status: R (Running), S (Success), F (Failed)
-- Pipeline check flag trước khi chạy
-- Nếu S và cob_dt đã xử lý → skip
```

### 5.4 Incremental Flow

```
Data mới: yellow_tripdata_2024-01.parquet
        │
        ▼
   ┌─────────────┐
   │   BRONZE    │  Append (không overwrite)
   │ yellow_trips│  → Chỉ thêm rows mới vào partition 2024-01
   └──────┬──────┘
          │
          ▼
   ┌─────────────┐
   │   SILVER    │  Overwrite partition 2024-01
   │ fact_trips  │  → Chỉ xử lý partition 2024-01
   └──────┬──────┘
          │
          ▼
   ┌─────────────┐
   │    GOLD     │  Overwrite partitions affected
   │ daily_rev   │  → Chỉ update aggregations cho 2024-01
   └─────────────┘
```

**Kết quả:** Pipeline xử lý ~6.5M rows (tháng mới) thay vì 78M rows (toàn bộ).

---

## 6. Schema Evolution

### Câu hỏi

> "Giả sử thay đổi schema — thêm 1 cột nữa, pipeline xử lý thế nào?"

### Trả lời

**Apache Iceberg hỗ trợ Schema Evolution native:**

### 6.1 Thêm cột mới

```sql
-- Thêm cột "tip_percentage" vào fact_trips
ALTER TABLE lakehouse.silver.fact_trips ADD COLUMN tip_percentage DOUBLE;
```

```python
# Code hiện tại trong transform_trips.py — thêm 1 dòng
df = df.withColumn("tip_percentage",
    F.when(F.col("total_amount") > 0,
           F.col("tip_amount") / F.col("total_amount") * 100)
     .otherwise(0))
```

### 6.2 Iceberg Schema Evolution Features

| Feature | Hỗ trợ | Giải thích |
|---------|--------|-----------|
| Add column | ✅ | Thêm cột mới |
| Drop column | ✅ | Xóa cột |
| Rename column | ✅ | Đổi tên cột |
| Reorder columns | ✅ | Thay đổi thứ tự |
| Widen types | ✅ | INT → BIGINT, FLOAT → DOUBLE |
| **Breaking changes** | ❌ | Không được thay đổi type existing columns |

### 6.3 Backward & Forward Compatibility

```
Schema v1: [trip_id, vendor_id, pickup_datetime, ...]
Schema v2: [trip_id, vendor_id, pickup_datetime, ..., tip_percentage]

Query với schema v2 trên data v1 → tip_percentage = NULL (forward compatible)
Query với schema v1 trên data v2 → Bỏ qua cột tip_percentage (backward compatible)
```

### 6.4 Trong dự án

```
1. Thêm cột trong DDL (ddl/iceberg_tables.sql)
2. Update ETL job trong jobs/silver/transform_trips.py
3. Iceberg tự handle schema evolution:
   - Existing rows: tip_percentage = NULL
   - New rows: tip_percentage = calculated value
   - Không cần rewrite toàn bộ data
```

**Kết luận:** Iceberg handle schema evolution tự nhiên — chỉ cần alter table + update code. Không cần downtime hay data rewrite.

---

## 7. Medallion Architecture

### Câu hỏi

> "Tại sao dùng Medallion Architecture? Tại sao phải phân thành 3 tầng?"

### Trả lời

**Medallion Architecture = Bronze → Silver → Gold**

### 7.1 Tại sao cần 3 tầng?

```
Nếu chỉ có 1 tầng:
Raw Parquet → Trực tiếp query → Dashboard
              ❌ Vấn đề:
              - Dữ liệu thô, nhiều NULLs, duplicates
              - Query chậm (phải filter mỗi lần)
              - Không có business logic

Với 3 tầng:
Raw → Cleansed → Aggregated → Dashboard
      ✅ Giải quyết:
      - Bronze: Lưu raw data + metadata
      - Silver: Data đã validated, cleansed
      - Gold: Business-ready aggregations
```

### 7.2 Chi tiết từng tầng

| Tầng | Purpose | Data Quality | Usage |
|------|---------|-------------|-------|
| **Bronze** | Lưu raw data nguyên bản | Thô, có thể có issues | Audit, reprocessing |
| **Silver** | Cleansed, validated, deduped | Đã pass DQ checks | Data analysis |
| **Gold** | Business aggregations | Business-ready | Dashboard, reporting |

### 7.3 Tại sao không bỏ tầng nào?

**Bỏ Bronze?**
- Nếu raw data bị mất → không thể reprocess
- Nếu cần audit trail → không có原始数据
- Schema evolution cần原始 data để verify

**Bỏ Silver?**
- Gold queries sẽ phải repeat cleansing logic
- Nhiều consumers cần cleaned data (không chỉ aggregations)
- DQ checks phải chạy trên cleaned data

**Bỏ Gold?**
- Dashboard queries sẽ phải repeat aggregation
- Performance sẽ chậm (query trên 74M rows mỗi lần)
- Business logic sẽ phân tán trong dashboard code

### 7.4 Benefits cụ thể trong dự án

```
Bronze (78M rows):
- Lưu toàn bộ raw data từ NYC TLC
- Metadata: _source_file, _ingested_at
- Partition by month cho efficient access

Silver (74M rows):
- Dedup: 78M → 74M (loại bỏ 4M duplicates)
- Filter: fare, distance, duration hợp lý
- SHA-256 surrogate key cho joins

Gold (747 + 6,328 + 168 rows):
- Pre-aggregated cho dashboard
- Query trên Gold: < 1 giây
- Query trên Silver: ~30 giây
- Query trên Bronze: ~60 giây
```

---

## 8. Fact vs Dimension

### Câu hỏi

> "Fact và Dimension khác nhau thế nào? Fact đại diện cho việc gì?"

### Trả lời

**Star Schema:**
```
            dim_zones
                │
                │ pickup_zone_id
                │
fact_trips ──── dim_zones
                │
                │ dropoff_zone_id
                │
            dim_zones
```

### 8.1 Fact Table — `fact_trips`

| Column | Type | Giải thích |
|--------|------|-----------|
| `trip_id` | STRING | Surrogate key (SHA-256) |
| `vendor_id` | INT | Manufacturer |
| `pickup_datetime` | TIMESTAMP | When |
| `pickup_zone_id` | INT | FK → Where (pickup) |
| `dropoff_zone_id` | INT | FK → Where (dropoff) |
| `passenger_count` | INT | How many |
| `trip_distance` | DOUBLE | How far |
| `fare_amount` | DOUBLE | How much (base) |
| `tip_amount` | DOUBLE | How much (tip) |
| `total_amount` | DOUBLE | How much (total) |

**Fact = Sự kiện (Event/Transaction)**
- Mỗi row = 1 chuyến taxi
- Chứa measurements (số tiền, khoảng cách, thời gian)
- Chứa foreign keys → dimensions
- Thường lớn (millions/billions rows)
- Thay đổi thường xuyên (mỗi ngày có trips mới)

### 8.2 Dimension Table — `dim_zones`

| Column | Type | Giải thích |
|--------|------|-----------|
| `zone_id` | INT | Primary key |
| `zone_name` | STRING | Description |
| `borough` | STRING | Category |
| `effective_from` | TIMESTAMP | SCD metadata |
| `effective_to` | TIMESTAMP | SCD metadata |
| `is_current` | BOOLEAN | Current flag |

**Dimension = Thực thể (Entity)**
- Mỗi row = 1 zone
- Chứa descriptive attributes (tên, borough)
- Thường nhỏ (hàng trăm/thousands rows)
- Ít thay đổi

### 8.3 Ví dụ phân biệt

```
FACT (fact_trips):
- 1 row = 1 chuyến taxi từ JFK Airport đến Manhattan lúc 8:30am, 3.2 miles, $15.50
- Measurement: distance, fare, duration
- References: pickup_zone=142, dropoff_zone=79

DIMENSION (dim_zones):
- 1 row = JFK Airport (zone 142), thuộc Queens borough
- Description: tên, vị trí, borough
```

---

## 9. Visualization & Business Questions

### Câu hỏi

> "Cái gì nên visualize thêm? Visualize hiện tại có phù hợp với dữ liệu và câu hỏi không?"

### Trả lời

### 9.1 Visualize hiện tại

| Question | Chart | Phù hợp? | Đánh giá |
|----------|-------|-----------|---------|
| Q1: Xu hướng doanh thu | Bar + Line (dual-axis) | ✅ Phù hợp | Shows trend rõ ràng |
| Q2: Doanh thu theo zone | Bar + Scatter | ✅ Phù hợp | Compares zones effectively |
| Q3: Nhu cầu theo giờ | Bar + Line | ✅ Phù hợp | Shows peak hours |

### 9.2 Visualize nên thêm

| Question | Chart type | Lý do |
|----------|-----------|-------|
| **Payment type distribution** | Pie/Donut chart | Biết tỷ lệ cash vs card |
| **Trip duration heatmap** | Calendar heatmap | Xu hướng theo ngày trong tuần |
| **Revenue by borough** | Choropleth map | Geographic distribution |
| **Tip percentage trend** | Line chart | Xu hướng tip theo thời gian |
| **Weekday vs Weekend comparison** | Grouped bar | So sánh patterns |
| **Seasonal trend** | Area chart | Xu hướng theo mùa |

### 9.3 Đánh giá overall

**Phù hợp:**
- ✅ 3 câu hỏi đều trả lời được bằng data hiện có
- ✅ Charts phù hợp với từng question type
- ✅ KPI cards cho overview

**Có thể cải thiện:**
- Thêm geographic visualization (map) cho Q2
- Thêm comparison (weekday vs weekend) cho Q3
- Thêm drill-down capability

---

## 10. Airflow & Orchestration

### Câu hỏi

> "Tại sao Airflow có operational overhead? Có orchestration nào khác không?"

### Trả lời

### 10.1 Airflow Operational Overhead

| Vấn đề | Chi tiết | Impact |
|--------|---------|--------|
| **Setup complexity** | Cần PostgreSQL metadata DB, webserver, scheduler | Nhiều services phải manage |
| **Learning curve** | Python DAG syntax, concepts (DagRun, TaskInstance) | Time to onboard |
| **Resource consumption** | Metadata DB grows, scheduler heartbeat | ~3GB memory cho cả stack |
| **Debugging** | Logs分散 nhiều nơi, task retry logic | Phức tạp hơn simple script |
| **Versioning** | DAG versioning, backfill scenarios | Cần careful deployment |

**Trong dự án:**
- Airflow stack: ~3GB memory (webserver + scheduler + postgres)
- Setup: 3 Docker images custom
- Learning: DAG syntax + SparkSubmitOperator configuration

### 10.2 Alternatives

| Tool | Advantage | Disadvantage |
|------|-----------|-------------|
| **Dagster** | Better developer experience, type-safe | Smaller ecosystem, younger |
| **Prefect** | Python-native, dynamic workflows | Less mature than Airflow |
| **Mage** | Simple setup, good for small teams | Newer, less community support |
| **dbt** | Great for transformations, SQL-first | Not for full pipelines |
| **Luigi** | Simple, lightweight | Not for production |
| **Argo Workflows** | Kubernetes-native, declarative | Requires K8s knowledge |
| **n8n / Make** | Visual, no-code | Limited for complex data pipelines |

### 10.3 Tại sao vẫn chọn Airflow

```
1. Ecosystem lớn nhất — nhiều integrations (Spark, Docker, S3, etc.)
2. Community support — documentation, tutorials, examples
3.成熟度 — Production-proven at scale
4. SparkSubmitOperator — native Spark integration
5. Flexibility — PythonOperator cho custom logic
6. Industry standard — dễ explain trong interview
```

---

## 11. CI/CD Pipeline

### Câu hỏi

> "CI/CD pipeline của em kiểm tra những gì?"

### Trả lời

**File: `.github/workflows/ci.yml`**

```yaml
name: CI Pipeline
on:
  push:
    branches: [main, develop]
  pull_request:
    branches: [main, develop]

jobs:
  lint-and-format:
    - Ruff lint (code style)
    - Black format (code formatting)

  unit-tests:
    - pytest tests/ (chạy unit tests)

  docker-build:
    - docker compose config (validate YAML)
    - docker build spark, airflow, streamlit images
```

### 11.1 Kiểm tra chi tiết

| Stage | Tool | Kiểm tra |
|-------|------|---------|
| **Lint** | Ruff | Code style, unused imports, syntax errors |
| **Format** | Black | Consistent formatting |
| **Unit Test** | pytest | Logic correctness |
| **Integration Test** | pytest | Project structure, configs |
| **Docker Build** | docker compose | Image build thành công |

### 11.2 Test coverage

```
tests/
├── test_integration.py       # 10+ checks:
│   ├── Required files exist
│   ├── docker-compose.yml valid
│   ├── No hardcoded secrets
│   ├── ETL modules importable
│   ├── DAG syntax valid
│   ├── .env.example complete
│   └── .gitignore covers .env
│
└── test_transform_trips.py   # 5+ checks:
    ├── Surrogate key determinism
    ├── Trip duration calculation
    ├── Negative fare filtering
    ├── Zero duration filtering
    └── Output schema validation
```

---

## 12. Testing & Data Quality

### Câu hỏi

> "Testing cái gì? Sử dụng thư viện gì? Test dữ liệu thật hay test unit/integration cho CI/CD?"

### Trả lời

### 12.1 Phân loại tests

| Level | Scope | Tool | Chạy khi nào |
|-------|-------|------|-------------|
| **Unit Test** | 1 function/module | pytest + PySpark | Mỗi commit |
| **Integration Test** | Project structure, configs | pytest | Mỗi commit |
| **DQ Check** | Data quality (18 checks) | PySpark + PostgreSQL | Mỗi DAG run |
| **Acceptance Test** | Business requirements | Manual | Trước release |

### 12.2 Unit Tests (test_transform_trips.py)

```python
# Thư viện: pytest + pyspark (local mode)
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .master("local[2]") \
        .appName("unit-tests") \
        .getOrCreate()

# Test 1: Surrogate key determinism
def test_surrogate_key_deterministic(spark):
    # Cùng input → cùng output key
    assert key1 == key2

# Test 2: SHA-256 length
def test_surrogate_key_length(spark):
    assert len(key) == 64  # SHA-256 hex

# Test 3: DQ filter
def test_negative_fare_filtered(spark):
    assert filtered_count == 4  # Only 1 negative fare excluded
```

### 12.3 Integration Tests (test_integration.py)

```python
# Test 1: Project structure
def test_required_files_exist():
    required = ["docker-compose.yml", "dags/nyctlc_pipeline_dag.py", ...]
    for f in required:
        assert Path(f).exists()

# Test 2: docker-compose.yml valid
def test_docker_compose_valid():
    result = subprocess.run(["docker", "compose", "config"], ...)
    assert result.returncode == 0

# Test 3: No hardcoded secrets
def test_no_hardcoded_secrets():
    # Scan all .py files for passwords
    assert "password123" not in all_code
```

### 12.4 Data Quality (run_dq_checks.py)

```python
# Thư viện: PySpark + psycopg2 (PostgreSQL)
checks = [
    {"name": "fact_trips_not_null_trip_id", "type": "not_null", "column": "trip_id"},
    {"name": "fact_trips_uniqueness_trip_id", "type": "uniqueness", "column": "trip_id"},
    {"name": "fact_trips_row_count", "type": "row_count", "min": 1000000},
    {"name": "fact_trips_range_fare", "type": "range", "column": "fare_amount", "min": 0, "max": 1000},
]
# Results → PostgreSQL: ops.dq_check_result
```

### 12.5 Tổng kết

```
CI/CD Pipeline:
├── Push code → GitHub
├── GitHub Actions triggers:
│   ├── Lint (Ruff)
│   ├── Format check (Black)
│   ├── Unit tests (pytest)
│   ├── Integration tests (pytest)
│   └── Docker build
└── All pass → Deploy to main

Production Pipeline:
├── Airflow trigger
├── Spark ETL jobs
├── DQ checks → PostgreSQL
├── Dashboard reads Gold + DQ
└── Alert if DQ fails
```

---

## 13. Câu Hỏi Liên Quan Dự Án

### 13.1 Spark Configuration

> "Spark session configure thế nào trong dự án?"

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

### 13.2 MinIO Setup

> "MinIO configure thế nào? Tại sao dùng MinIO thay vì S3 thật?"

```yaml
# docker-compose.yml
minio:
  image: minio/minio:RELEASE.2025-09-07
  command: server /data --console-address ":9001"
  environment:
    MINIO_ROOT_USER: minioadmin
    MINIO_ROOT_PASSWORD: minioadmin123

mc:
  image: minio/mc:2025-08-13
  depends_on: [minio]
  entrypoint: >
    /bin/sh -c "
    mc alias set local http://minio:9000 minioadmin minioadmin123;
    mc mb local/nexlab-lakehouse;
    "
```

**Tại sao MinIO:**
- **Free & open-source** — không cần AWS account
- **S3-compatible** — code viết cho MinIO chạy được trên S3 thật
- **Local development** — không cần internet
- **Demo purposes** — dễ show trong interview

### 13.3 PostgreSQL Metadata

> "PostgreSQL dùng để làm gì? Schema nào?"

```sql
-- docker/postgres/init/00_init.sql
CREATE SCHEMA IF NOT EXISTS ops;

-- ETL status tracking
CREATE TABLE ops.flag_job_etl (
    job_name VARCHAR(100),
    layer VARCHAR(20),        -- bronze, silver, gold
    cob_dt DATE,
    status VARCHAR(1),        -- R=Running, S=Success, F=Failed
    started_at TIMESTAMP,
    finished_at TIMESTAMP
);

-- Data quality results
CREATE TABLE ops.dq_check_result (
    check_name VARCHAR(100),
    check_type VARCHAR(50),   -- not_null, uniqueness, row_count, range
    status VARCHAR(10),       -- PASS, FAIL, WARN
    expected_value TEXT,
    actual_value TEXT,
    created_at TIMESTAMP
);

-- Pipeline audit log
CREATE TABLE ops.pipeline_runs (
    dag_id VARCHAR(100),
    run_id VARCHAR(100),
    status VARCHAR(20),
    started_at TIMESTAMP,
    finished_at TIMESTAMP
);
```

### 13.4 Trino Query

> "Trino query Gold layer thế nào? Tại sao dùng Trino?"

```sql
-- Query qua Trino (port 8088)
-- Catalog: lakehouse
-- Schema: gold

SELECT
    trip_date,
    SUM(total_amount) as daily_revenue,
    COUNT(*) as total_trips
FROM lakehouse.gold.mart_daily_revenue
GROUP BY trip_date
ORDER BY trip_date;
```

**Tại sao Trino:**
- **MPP query engine** — query nhanh trên large dataset
- **Iceberg native** — đọc trực tiếp Iceberg tables
- **ANSI SQL** — query dễ hơn PySpark
- **No data movement** — query trên data ở MinIO, không cần copy

### 13.5 Dashboard Connection

> "Dashboard kết nối với Trino thế nào? Có performance issue không?"

```python
# dashboard/app.py
import trino

def query_trino(sql):
    conn = trino.connect(
        host="trino",
        port=8080,
        catalog="lakehouse",
        schema="gold"
    )
    return pd.read_sql(sql, conn)

# Query Gold layer (pre-aggregated)
# 747 rows → query < 1 giây
# Nếu query Silver (74M rows) → ~30 giây
# Nếu query Bronze (78M rows) → ~60 giây
```

---

## 14. Apache Iceberg — Table Format cho Data Lake

### Câu hỏi

> "Apache Iceberg là gì? Tại sao dùng Iceberg thay vì Hive table format hay Delta Lake?"

### Trả lời

**Apache Iceberg là open-source table format — định nghĩa cách data được tổ chức, versioned, và truy cập trên object storage (S3/MinIO).**

Iceberg KHÔNG phải database hay query engine — nó là "tờ giấy ghi cách data được sắp xếp".

```
┌──────────────────────────────────────────────────────┐
│                    APPLICATION LAYER                  │
│              Spark / Trino / Flink                     │
├──────────────────────────────────────────────────────┤
│                  TABLE FORMAT LAYER                    │
│              ★ Apache Iceberg ★                       │
│  (schema, partitioning, snapshots, metadata)          │
├──────────────────────────────────────────────────────┤
│                 STORAGE LAYER                         │
│            MinIO (S3-compatible)                      │
└──────────────────────────────────────────────────────┘
```

### 14.1 Iceberg cung cấp gì?

| Feature | Giải thích | Benefit |
|---------|-----------|---------|
| **Schema Evolution** | Thêm/xóa/rename cột không cần rewrite data | Không downtime |
| **Partition Evolution** | Thay đổi partition strategy trên data cũ | Không cần re-partition |
| **Snapshot Isolation** | Mỗi write tạo snapshot mới | Consistent reads, time travel |
| **Hidden Partitioning** | User query theo `trip_date`, Iceberg tự partition | Không cần biết partition logic |
| **ACID Transactions** |原子性 trên object storage | Không partial writes |
| **Time Travel** | Query data tại version trước | Debug, audit, rollback |
| **Schema Validation** | Bắt buộc đúng schema khi write | Không corrupt data |

### 14.2 Iceberg Metadata Architecture

```
Metadata Layer (truy vấn trước khi đọc data):

┌─────────────────────────┐
│   Current Snapshot      │  ← "Đọc version nào?"
│   (pointer)             │
└──────────┬──────────────┘
           │
┌──────────▼──────────────┐
│   Snapshot List         │  ← "Có bao nhiêu version?"
│   (history)             │
└──────────┬──────────────┘
           │
┌──────────▼──────────────┐
│   Manifest List         │  ← "Data files nào thuộc snapshot này?"
│   (file listing)        │
└──────────┬──────────────┘
           │
┌──────────▼──────────────┐
│   Manifest Files        │  ← "File nào chứa partition nào? Column stats?"
│   (partition + stats)   │
└──────────┬──────────────┘
           │
┌──────────▼──────────────┐
│   Data Files            │  ← Actual Parquet data
│   (Parquet on MinIO)    │
└─────────────────────────┘
```

**Khi query:** Spark/Trino đọc metadata trước → dùng column stats để skip files không match → chỉ đọc data cần thiết.

### 14.3 Iceberg trong dự án

```python
# DDL: Tạo Iceberg table
CREATE TABLE lakehouse.bronze.yellow_trips (
    vendor_id INT,
    pickup_datetime TIMESTAMP,
    ...
) USING iceberg
PARTITIONED BY (MONTH(cob_dt))
TBLPROPERTIES ('write.target-file-size-bytes' = '268435456');

# Write: Spark ghi data + Iceberg tự update metadata
df.write.format("iceberg").mode("append").saveAsTable("bronze.yellow_trips")

# Query: Spark đọc metadata trước, chỉ load partitions cần
SELECT * FROM lakehouse.silver.fact_trips WHERE cob_dt = '2023-06-01';
```

### 14.4 So sánh Iceberg vs Delta Lake vs Hive

| Feature | Iceberg | Delta Lake | Hive |
|---------|---------|------------|------|
| **Partition Evolution** | ✅ | ❌ | ❌ |
| **Hidden Partitioning** | ✅ | ❌ | ❌ |
| **Schema Evolution** | ✅ Full | ✅ Basic | ❌ |
| **Time Travel** | ✅ | ✅ | ❌ |
| **ACID** | ✅ | ✅ | ❌ |
| **Query Engine** | Spark, Trino, Flink, Dremio | Spark mainly | Spark, Hive, Trino |
| **Metadata** | REST Catalog / Hadoop | Transaction log | Metastore DB |
| **Open Standard** | ✅ Apache | ❌ Databricks | ✅ Apache |

**Tại sao chọn Iceberg cho dự án:**
- **Multi-engine support** — Spark để ETL, Trino để query
- **REST Catalog** — metadata managed centrally, không cần Hadoop metastore
- **Open source** — không lock-in vào vendor nào

---

## 15. Iceberg REST Catalog

### Câu hỏi

> "Iceberg REST Catalog là gì? Tại sao cần catalog? Nó khác gì Hive Metastore?"

### Trả lời

**Catalog = "Thư mục index" — nói cho Spark/Trino biết table nào ở đâu, schema是什么, partitions是什么.**

```
┌──────────────┐     ┌──────────────────┐     ┌──────────────┐
│    Spark     │────▶│  REST Catalog    │────▶│   MinIO      │
│   (ETL)      │     │  (iceberg-rest)  │     │  (data)      │
└──────────────┘     └──────────────────┘     └──────────────┘
                           │
                     ┌─────▼─────┐
                     │  SQLite   │  ← Metadata store (table locations, schemas)
                     └───────────┘
```

### 15.1 REST Catalog hoạt động thế nào?

```
1. Spark: "SELECT * FROM lakehouse.silver.fact_trips"
        ↓
2. REST Catalog API: GET /v1/namespaces/silver/tables/fact_trips
        ↓
3. Catalog trả về: table location = "s3a://nexlab-lakehouse/silver/fact_trips/"
                    schema = [trip_id STRING, vendor_id INT, ...]
                    partition spec = [cob_dt]
        ↓
4. Spark: đọc Parquet files từ MinIO dùng location info
        ↓
5. Query result returned
```

### 15.2 Tại sao REST Catalog thay vì Hive Metastore?

| Feature | REST Catalog | Hive Metastore |
|---------|-------------|----------------|
| **Deployment** | Single Docker container | Complex (MySQL + Metastore service) |
| **Protocol** | HTTP/REST (standard) | Thrift (legacy) |
| **Backend** | SQLite / PostgreSQL / DynamoDB | MySQL / PostgreSQL |
| **Multi-engine** | ✅ Bất kỳ engine nào gọi REST API | ⚠️ Cần Thrift client |
| **Dependencies** | Minimal | Hadoop ecosystem |
| **Config trong dự án** | 1 service, 384MB RAM | Would need MySQL + Metastore |

### 15.3 Trong dự án — Configuration

```yaml
# docker-compose.yml
iceberg-rest:
  image: tabulario/iceberg-rest:1.6.0
  environment:
    CATALOG_WAREHOUSE: s3://nexlab-lakehouse
    CATALOG_IO_IMPL: org.apache.iceberg.aws.s3.S3FileIO
    CATALOG_S3_ENDPOINT: http://minio:9000
    CATALOG_S3_ACCESS_KEY_ID: minioadmin
    CATALOG_S3_SECRET_ACCESS_KEY: minioadmin123
  ports: ["8181:8181"]
```

```python
# Spark config kết nối REST Catalog
.config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
.config("spark.sql.catalog.lakehouse.type", "REST")
.config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
```

```properties
# Trino config (lakehouse.properties)
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest.uri=http://iceberg-rest:8181
```

→ **Cả Spark và Trino đều dùng chung 1 REST Catalog → consistent view của data.**

---

## 16. MinIO — Object Storage (S3-compatible)

### Câu hỏi

> "MinIO là gì? Tại sao dùng MinIO thay vì S3 thật hay HDFS? Cách upload và query data từ MinIO?"

### Trả lời

**MinIO = Open-source object storage, S3 API compatible — chạy locally, behaves giống AWS S3.**

### 16.1 MinIO concepts

```
AWS S3 Concept          MinIO Equivalent
─────────────────       ─────────────────
Bucket                  Bucket (nexlab-lakehouse)
Object                  Object (Parquet files)
Prefix/Folder           Prefix (raw/, bronze/, silver/)
Region                  Local filesystem (/data)
```

**Trong dự án:**
```
s3://nexlab-lakehouse/          ← Bucket
├── raw/                        ← Source files uploaded here
│   ├── yellow_tripdata_2023-01.parquet
│   ├── yellow_tripdata_2023-02.parquet
│   └── ... (12 files)
├── bronze/                     ← Iceberg table data
│   └── yellow_trips/
│       └── cob_dt=2023-01-31/
│           ├── data-00001.parquet
│           └── data-00002.parquet
├── silver/
│   ├── fact_trips/
│   └── dim_zones/
└── gold/
    ├── mart_daily_revenue/
    ├── mart_zone_stats/
    └── mart_hourly_patterns/
```

### 16.2 MinIO Architecture trong Docker

```
┌─────────────────────────────────────┐
│           Docker Network            │
│            (nexlab_net)             │
│                                     │
│  ┌─────────┐    ┌─────────────────┐ │
│  │  MinIO   │    │  MinIO Client   │ │
│  │ (server) │◀───│     (mc)        │ │
│  │ :9000    │    │ Init container  │ │
│  │ :9001    │    │ Tạo bucket      │ │
│  └────┬─────┘    └─────────────────┘ │
│       │                              │
│       ▼  S3 API (HTTP)              │
│  ┌─────────┐  ┌──────────┐          │
│  │  Spark  │  │  Trino   │          │
│  └─────────┘  └──────────┘          │
└─────────────────────────────────────┘
```

### 16.3 mc (MinIO Client) Operations

```bash
# Alias — cấu hình kết nối
mc alias set local http://minio:9000 minioadmin minioadmin123

# Tạo bucket
mc mb local/nexlab-lakehouse

# Upload files
mc cp data/raw/*.parquet local/nexlab-lakehouse/raw/

# List files
mc ls local/nexlab-lakehouse/raw/

# Check size
mc du local/nexlab-lakehouse/
```

### 16.4 Tại sao MinIO thay vì alternatives?

| Option | Advantage | Disadvantage | chosen? |
|--------|-----------|-------------|---------|
| **MinIO** | Free, S3-compatible, local, single binary | Không distributed | ✅ |
| **AWS S3** | Production-proven, unlimited scale | Cần AWS account, internet, costs | ❌ |
| **HDFS** | Native Hadoop integration | Complex setup, Java overhead | ❌ |
| **Azure Blob** | Cloud integration | Vendor lock-in | ❌ |
| **Local filesystem** | Đơn giản nhất | Không S3-compatible, không scalable | ❌ |

**MinIO được chọn vì:** Demo environment, không cần internet, code compatible với S3 production.

---

## 17. Apache Spark — Distributed Processing

### Câu hỏi

> "Spark session configure thế nào? Spark Master vs Worker là gì? Tại sao chỉ dùng 1 worker?"

### Trả lời

### 17.1 Spark Architecture trong dự án

```
┌─────────────────────────────────────────────┐
│              Spark Master (:7077)            │
│         (Resource Manager, 1200MB)          │
│                                             │
│    ┌───────────────────────────────────┐    │
│    │       Spark Worker (:8089)        │    │
│    │       (1600MB, 1 core, 1GB exec)  │    │
│    │                                   │    │
│    │   ┌──────────────────────────┐    │    │
│    │   │      Executor            │    │    │
│    │   │   - 1 core               │    │    │
│    │   │   - 1GB memory           │    │    │
│    │   │   - Runs ETL jobs        │    │    │
│    │   └──────────────────────────┘    │    │
│    └───────────────────────────────────┘    │
└─────────────────────────────────────────────┘
```

### 17.2 Spark Session Configuration

```python
# jobs/shared/spark_session.py
spark = SparkSession.builder \
    .appName("nexlab-pipeline") \
    # ===== Iceberg Catalog =====
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.lakehouse.type", "REST") \
    .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181") \
    # ===== S3/MinIO I/O =====
    .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://minio:9000") \
    .config("spark.sql.catalog.lakehouse.s3.access-key", "minioadmin") \
    .config("spark.sql.catalog.lakehouse.s3.secret-key", "minioadmin123") \
    # ===== Performance =====
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()
```

**Giải thích từng config:**

| Config | Purpose | Tại sao |
|--------|---------|---------|
| `catalog.lakehouse` | Tên catalog | Đặt tên "lakehouse" cho Iceberg catalog |
| `catalog.type=REST` | Dùng REST API | Kết nối iceberg-rest service |
| `io-impl=S3FileIO` | Dùng S3 I/O | Đọc/ghi từ MinIO qua S3 API |
| `s3.endpoint` | MinIO endpoint | Local MinIO, không phải AWS |
| `partitionOverwriteMode=dynamic` | Dynamic partition overwrite | Chỉ overwrite partition được chỉ định |
| `shuffle.partitions=8` | Số partitions khi shuffle | Phù hợp với 1 worker core |

### 17.3 JAR Dependencies

```dockerfile
# docker/spark/Dockerfile
FROM apache/spark:3.5.0

# Iceberg + S3 JARs
ADD https://.../iceberg-spark-runtime-3.5_2.12-1.4.3.jar /opt/spark/jars/
ADD https://.../iceberg-aws-bundle-1.4.3.jar /opt/spark/jars/
ADD https://.../hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD https://.../aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
ADD https://.../postgresql-42.7.1.jar /opt/spark/jars/
```

| JAR | Purpose |
|-----|---------|
| `iceberg-spark-runtime` | Spark- Iceberg integration |
| `iceberg-aws-bundle` | S3FileIO implementation |
| `hadoop-aws` | Hadoop S3A filesystem |
| `aws-java-sdk-bundle` | AWS SDK cho S3 operations |
| `postgresql` | JDBC driver — Spark write DQ results to PostgreSQL |

### 17.4 Tại sao chỉ 1 Worker?

```
Dữ liệu: 78M rows, ~18GB on disk
Partition: 12 monthly partitions
Per partition: ~6.5M rows, ~1.5GB

Spark config:
- 1 Worker × 1 core × 1GB executor
- Shuffle partitions = 8
- Dynamic allocation = false

→ 1 Worker đủ vì:
1. Data vừa phải (78M rows fitting trong 1 worker's disk spilling)
2. Chi phí setup thấp (demo project)
3. Có thể scale lên 4 workers nếu cần
```

---

## 18. Apache Trino — OLAP Query Engine

### Câu hỏi

> "Trino là gì? Trino khác Spark thế nào? Tại sao dùng cả 2?"

### Trả lời

**Trino = Distributed SQL query engine — query dữ liệu từ nhiều nguồn (Iceberg, PostgreSQL, MySQL...) bằng ANSI SQL, không cần ETL.**

### 18.1 Spark vs Trino

| Feature | Apache Spark | Apache Trino |
|---------|-------------|-------------|
| **Primary use** | Data processing (ETL) | Data querying (OLAP) |
| **Language** | PySpark, Scala, SQL | SQL only |
| **Execution** | Batch (lazy → run) | Interactive (fast response) |
| **Write data** | ✅ Yes | ❌ Read-only |
| **Data source** | Iceberg, Parquet, JDBC | Iceberg, JDBC, 100+ connectors |
| **Latency** | Seconds-minutes | Milliseconds-seconds |
| **Use in project** | ETL: Bronze→Silver→Gold | Dashboard: query Gold layer |

```
Pipeline Flow:
                    WRITES                           READS
  Raw Data ──────▶ Spark ETL ──────▶ Gold Tables ◀────── Trino ──────▶ Dashboard
                 (processing)        (Iceberg)         (querying)
```

### 18.2 Trino Architecture trong dự án

```yaml
# docker-compose.yml
trino:
  image: trinodb/trino:435
  ports: ["8088:8080"]
  volumes:
    - ./docker/trino/etc:/etc/trino:ro
```

```
┌─────────────────────────────────────────────┐
│           Trino Coordinator (:8080)         │
│              (1200MB RAM)                    │
│                                             │
│  ┌─────────────────────────────────────┐    │
│  │  Parser → Optimizer → Planner       │    │
│  │                                     │    │
│  │  SQL → Logical Plan → Physical Plan │    │
│  └─────────────────────────────────────┘    │
│                    │                         │
│        ┌───────────▼───────────┐            │
│        │  Iceberg Connector   │            │
│        │  (REST Catalog)      │            │
│        └───────────┬───────────┘            │
└────────────────────┼────────────────────────┘
                     │
              ┌──────▼──────┐
              │ Iceberg REST│
              │  Catalog    │
              └──────┬──────┘
                     │
              ┌──────▼──────┐
              │    MinIO    │
              └─────────────┘
```

### 18.3 Trino Catalog Configuration

```properties
# docker/trino/etc/catalog/lakehouse.properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest.uri=http://iceberg-rest:8181
```

### 18.4 Query Examples

```sql
-- Query Gold layer qua Trino
SELECT trip_date, SUM(total_amount) as revenue
FROM lakehouse.gold.mart_daily_revenue
GROUP BY trip_date
ORDER BY trip_date;

-- Query DQ results (PostgreSQL qua Trino)
SELECT * FROM lakehouse.ops.dq_check_result
WHERE status = 'FAIL';
```

**Kết luận:** Spark xử lý data (ETL), Trino query data (OLAP). Cả hai đều truy cập cùng Iceberg tables qua REST Catalog → consistent view.

---

## 19. PostgreSQL — Metadata Store

### Câu hỏi

> "PostgreSQL dùng để làm gì trong data platform? Tại sao không lưu metadata trong Iceberg?"

### Trả lời

**PostgreSQL = Operational metadata store — theo dõi ETL status, DQ results, pipeline runs. KHÔNG lưu actual data.**

### 19.1 PostgreSQL Role

```
┌─────────────────────────────────────────────────────┐
│                   DATA FLOW                         │
│                                                     │
│  Iceberg Tables ← actual data (78M rows)           │
│  PostgreSQL ← operational metadata only             │
│                                                     │
│  ┌─────────────────────────────────────────────┐    │
│  │            PostgreSQL (ops schema)           │    │
│  │                                             │    │
│  │  ops.flag_job_etl      → ETL job status    │    │
│  │  ops.dq_check_result   → DQ check results  │    │
│  │  ops.pipeline_runs     → Pipeline audit     │    │
│  └─────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────┘
```

### 19.2 Schema Design

```sql
-- 1. ETL Status Tracking
CREATE TABLE ops.flag_job_etl (
    job_name    VARCHAR(100),    -- 'ingest_trips', 'transform_trips'
    layer       VARCHAR(20),     -- 'bronze', 'silver', 'gold'
    cob_dt      DATE,            -- Calendar operation date
    status      VARCHAR(1),      -- 'R'=Running, 'S'=Success, 'F'=Failed
    started_at  TIMESTAMP,
    finished_at TIMESTAMP,
    UNIQUE (job_name, cob_dt)   -- 1 job chỉ có 1 status/cob_dt
);

-- 2. Data Quality Results
CREATE TABLE ops.dq_check_result (
    check_name   VARCHAR(100),   -- 'fact_trips_not_null_trip_id'
    check_type   VARCHAR(50),    -- 'not_null', 'uniqueness', 'range'
    status       VARCHAR(10),    -- 'PASS', 'FAIL', 'WARN'
    expected_value TEXT,
    actual_value   TEXT,
    created_at   TIMESTAMP
);

-- 3. Pipeline Audit Log
CREATE TABLE ops.pipeline_runs (
    dag_id      VARCHAR(100),
    run_id      VARCHAR(100),
    status      VARCHAR(20),     -- 'success', 'failed'
    started_at  TIMESTAMP,
    finished_at TIMESTAMP
);
```

### 19.3 Tại sao không dùng Iceberg cho metadata?

| Requirement | Iceberg | PostgreSQL |
|-------------|---------|------------|
| **Query latency** | Seconds (scan Parquet) | Milliseconds (B-tree index) |
| **Row count** | Millions | Thousands |
| **Update pattern** | Batch overwrite | Row-level INSERT/UPDATE |
| **Transaction** | Iceberg ACID | PostgreSQL ACID |
| **Concurrency** | Read-optimized | Read-Write optimized |
| **Use case** | Large analytical data | Small operational metadata |

**Kết luận:** PostgreSQL cho metadata vì query nhanh, update row-level, transactional. Iceberg cho analytical data vì scale, columnar, partitioning.

---

## 20. Docker Compose — Service Orchestration

### Câu hỏi

> "Docker Compose orchestrate thế nào? Các services kết nối ra sao? Memory allocation?"

### Trả lời

### 20.1 Docker Services Overview

```yaml
# docker-compose.yml — 9 services, ~7GB total memory
services:
  # ===== METADATA =====
  postgres:     { image: postgres:15-alpine,       port: 5432,  mem: 400MB  }

  # ===== STORAGE =====
  minio:        { image: minio/minio,              port: 9000,  mem: 384MB  }
  mc:           { image: minio/mc,                 port: -,     mem: n/a    }

  # ===== CATALOG =====
  iceberg-rest: { image: tabulario/iceberg-rest,   port: 8181,  mem: 384MB  }

  # ===== PROCESSING =====
  spark-master: { image: nexlab-spark:3.5.0,       port: 7077,  mem: 1200MB }
  spark-worker: { image: nexlab-spark:3.5.0,       port: 8089,  mem: 1600MB }

  # ===== QUERY =====
  trino:        { image: trinodb/trino:435,        port: 8088,  mem: 1200MB }

  # ===== SERVING =====
  streamlit:    { image: nexlab-streamlit,         port: 8501,  mem: 512MB  }

  # ===== ORCHESTRATION =====
  airflow-web:  { image: nexlab-airflow:2.10.0,    port: 8080,  mem: 800MB  }
  airflow-sch:  { image: nexlab-airflow:2.10.0,    port: -,     mem: 1300MB }
```

### 20.2 Service Dependency Graph

```
                    ┌─────────────┐
                    │ PostgreSQL  │
                    │   :5432     │
                    └──────┬──────┘
                           │
         ┌─────────────────┼─────────────────┐
         │                 │                 │
    ┌────▼────┐     ┌──────▼──────┐    ┌────▼────┐
    │  MinIO  │     │Airflow Web  │    │  Trino  │
    │  :9000  │     │   :8080     │    │  :8088  │
    └────┬────┘     └──────┬──────┘    └────┬────┘
         │                 │                │
    ┌────▼──────────┐  ┌───▼───────┐       │
    │Iceberg REST   │  │Airflow    │       │
    │   :8181       │  │Scheduler  │       │
    └────┬──────────┘  └───┬───────┘       │
         │                 │                │
    ┌────▼────┐     ┌──────▼──────┐        │
    │  Spark  │◀────│  Submit     │        │
    │ Worker  │     │  Operator   │        │
    └─────────┘     └─────────────┘        │
                                           │
                                    ┌──────▼──────┐
                                    │  Streamlit  │
                                    │   :8501     │
                                    └─────────────┘
```

### 20.3 Health Checks

```yaml
minio:
  healthcheck:
    test: ["CMD", "mc", "ready", "local"]
    interval: 10s
    retries: 5

postgres:
  healthcheck:
    test: ["CMD-SHELL", "pg_isready -U postgres"]
    interval: 5s
    retries: 5

iceberg-rest:
  healthcheck:
    test: ["CMD", "wget", "--spider", "-q", "http://localhost:8181"]
    interval: 10s
```

### 20.4 Docker Network

```yaml
networks:
  nexlab_net:
    driver: bridge

# Tất cả services đều kết nối quanexlab_net
# Service names = DNS names (e.g., "minio", "postgres", "iceberg-rest")
```

---

## 21. Streamlit Dashboard

### Câu hỏi

> "Streamlit dashboard kết nối với data source thế nào? Tại sao dùng Streamlit thay vì Grafana hay Superset?"

### Trả lời

### 21.1 Dashboard Architecture

```
┌─────────────────────────────────────────────┐
│         Streamlit Dashboard (:8501)         │
│              (512MB RAM)                    │
│                                             │
│  ┌────────────────┐  ┌────────────────┐    │
│  │  Trino Client  │  │  PostgreSQL    │    │
│  │  (Gold data)   │  │  (DQ results)  │    │
│  └───────┬────────┘  └───────┬────────┘    │
└──────────┼───────────────────┼─────────────┘
           │                   │
     ┌─────▼─────┐      ┌─────▼─────┐
     │   Trino   │      │ PostgreSQL │
     │   :8088   │      │   :5432    │
     └───────────┘      └───────────┘
```

### 21.2 Code

```python
# dashboard/app.py
import trino
import streamlit as st
import pandas as pd

@st.cache_data(ttl=300)  # Cache 5 phút
def query_gold(sql: str) -> pd.DataFrame:
    conn = trino.connect(
        host="trino",
        port=8080,
        catalog="lakehouse",
        schema="gold"
    )
    return pd.read_sql(sql, conn)

# 1. KPI Cards
col1, col2, col3 = st.columns(3)
col1.metric("Total Revenue", f"${revenue:,.0f}")
col2.metric("Total Trips", f"{trips:,.0f}")
col3.metric("Avg Fare", f"${avg_fare:.2f}")

# 2. Charts (Plotly)
st.plotly_chart(fig_revenue_trend)
st.plotly_chart(fig_zone_comparison)
st.plotly_chart(fig_hourly_demand)
```

### 21.3 Tại sao Streamlit?

| Tool | Advantage | Disadvantage | chosen? |
|------|-----------|-------------|---------|
| **Streamlit** | Python-native, rapid prototyping, Plotly | Not for production at scale | ✅ |
| **Grafana** | Production-ready, alerting | Limited Python, needs plugins for Iceberg | ❌ |
| **Apache Superset** | Feature-rich, SQL-first | Complex setup, heavy | ❌ |
| **Dash** | Flexible, Plotly-based | More boilerplate than Streamlit | ❌ |
| **Tableau/PowerBI** | Enterprise features | Commercial, not Python-native | ❌ |

**Streamlit chosen vì:** Đơn giản, Python-only, nhanh prototype, Plotly integration tốt, phù hợp demo project.

### 21.4 Bilingual Support

```python
# Language toggle
lang = st.sidebar.selectbox("Language", ["English", "Tiếng Việt"])

texts = {
    "en": {"title": "NYC Taxi Trip Analysis", "revenue": "Total Revenue"},
    "vi": {"title": "Phân Tích Chuyến Taxi NYC", "revenue": "Tổng Doanh Thu"}
}
st.title(texts[lang]["title"])
```

---

## 22. Structured Logging với structlog

### Câu hỏi

> "Tại sao dùng structlog thay vì print() hay logging chuẩn? JSON log format có lợi ích gì?"

### Trả lời

**structlog = Structured logging library — tạo JSON logs machine-readable, dễ parse và search.**

### 22.1 So sánh logging approaches

```python
# ❌ print() — không có timestamp, level, context
print("Starting ingestion")
print(f"Processed {count} rows")

# ❌ logging chuẩn — semi-structured, khó parse
logging.info("Starting ingestion for file %s", filename)

# ✅ structlog — structured, machine-readable, contextual
logger.info("ingestion_started", file=filename, layer="bronze")
logger.info("ingestion_completed", file=filename, rows=78000000, duration_sec=342)
```

### 22.2 Output comparison

```
print():
  Starting ingestion yellow_tripdata_2023-01.parquet

logging():
  2026-07-30 10:00:00 INFO Starting ingestion yellow_tripdata_2023-01.parquet

structlog (JSON):
  {"event": "ingestion_started", "file": "yellow_tripdata_2023-01.parquet",
   "layer": "bronze", "timestamp": "2026-07-30T10:00:00Z"}
```

### 22.3 Trong dự án

```python
# jobs/shared/logger.py
import structlog

logger = structlog.get_logger()

# Trong ETL job
logger.info("ingestion_started",
    file="yellow_tripdata_2023-01.parquet",
    layer="bronze",
    cob_dt="2023-01-31"
)
logger.info("ingestion_completed",
    file="yellow_tripdata_2023-01.parquet",
    rows=6500000,
    duration_sec=342
)
```

**Lợi ích:**
- **Log aggregation** — ELK/Datadog parse JSON automatically
- **Filtering** — `grep '"event":"ingestion_started"'`
- **Metrics** — extract `rows`, `duration_sec` cho monitoring
- **Context binding** — mỗi job tự attach metadata

---

## 23. ETL Flag Tracking & Idempotency

### Câu hỏi

> "ETL flag tracking hoạt động thế nào? Tại sao cần idempotency? Pipeline chạy lại có bị duplicate không?"

### Trả lời

### 23.1 ETL Flag Flow

```sql
-- PostgreSQL: ops.flag_job_etl
-- Mỗi job khi chạy:
--   1. INSERT status = 'R' (Running)
--   2. Khi xong: UPDATE status = 'S' (Success) hoặc 'F' (Failed)
```

```
Pipeline Execution Flow:

  ┌─────────────────────────────────────────────┐
  │ 1. CHECK flag (SqlSensor)                  │
  │    SELECT status FROM ops.flag_job_etl      │
  │    WHERE job_name = 'ingest_trips'          │
  │    AND status = 'S'                         │
  │    → Nếu chưa Success → WAIT                │
  └──────────────────┬──────────────────────────┘
                     │
  ┌──────────────────▼──────────────────────────┐
  │ 2. SET flag = 'R' (Running)                │
  │    INSERT INTO ops.flag_job_etl             │
  │    VALUES ('transform_trips', 'silver',     │
  │            cob_dt, 'R', NOW(), NULL)        │
  └──────────────────┬──────────────────────────┘
                     │
  ┌──────────────────▼──────────────────────────┐
  │ 3. EXECUTE Spark job                        │
  │    spark-submit transform_trips.py          │
  └──────────────────┬──────────────────────────┘
                     │
  ┌──────────────────▼──────────────────────────┐
  │ 4. UPDATE flag = 'S' (Success) or 'F'       │
  │    UPDATE ops.flag_job_etl SET status = 'S' │
  │    WHERE job_name = 'transform_trips'       │
  └─────────────────────────────────────────────┘
```

### 23.2 Idempotency — Chạy lại an toàn

**Idempotency = Chạy pipeline 2 lần với cùng input → kết quả giống nhau, không duplicate.**

```python
# Bronze: Append mode → KHÔNG idempotent (cần file tracking)
df.write.format("iceberg").mode("append").saveAsTable("bronze.yellow_trips")
# → Nếu chạy 2 lần: duplicate rows!
# Giải pháp: Track files đã ingest trong metadata

# Silver: OverwritePartitions → Idempotent ✅
df.write.format("iceberg").mode("overwrite") \
  .option("overwriteExpressions", "cob_dt = '2023-01-31'") \
  .saveAsTable("silver.fact_trips")
# → Chạy 2 lần: cùng kết quả, partition bị overwrite

# Gold: OverwritePartitions → Idempotent ✅
df.write.format("iceberg").mode("overwrite") \
  .option("overwriteExpressions", "cob_dt = '2023-01-31'") \
  .saveAsTable("gold.mart_daily_revenue")
```

### 23.3 Cross-DAG Dependencies

```
DAG 1: nyctlc_pipeline_dag
  bronze_ingest_trips
       ↓
  silver_transform_trips  →  SET flag_job_etl (transform_trips, 'S')
       ↓
  gold_daily_revenue

DAG 2 (hypothetical): another_dag
  SqlSensor: check flag_job_etl where job='transform_trips' AND status='S'
       ↓
  downstream_task
```

---

## 24. Partitioning Strategy

### Câu hỏi

> "Tại sao partition theo tháng? Có partition strategy nào khác không? Partition pruning hoạt động thế nào?"

### Trả lời

### 24.1 Partition Strategy trong dự án

| Table | Partitioning | Reason |
|-------|-------------|--------|
| `bronze.yellow_trips` | `MONTH(cob_dt)` | Raw data, query theo tháng |
| `silver.fact_trips` | `cob_dt` (DATE) | Query theo ngày cụ thể |
| `gold.mart_daily_revenue` | `cob_dt` (DATE) | Query theo ngày |
| `gold.mart_zone_stats` | `cob_dt` (DATE) | Query theo tháng |
| `gold.mart_hourly_patterns` | `cob_dt` (DATE) | Query theo ngày |

### 24.2 Partition Pruning

```
Query: SELECT * FROM silver.fact_trips WHERE cob_dt = '2023-06-15'

WITHOUT partition pruning:
  → Scan ALL 74M rows → ~30 giây

WITH partition pruning:
  → Iceberg metadata: cob_dt='2023-06-15' → 1 partition, ~200K rows
  → Scan 200K rows → < 1 giây
```

```
Iceberg Metadata Lookup:

1. Query predicate: cob_dt = '2023-06-15'
2. Manifest file: partition value = '2023-06-15' → 1 data file
3. Skip: all other 364 daily partitions (364 files not read)
4. Read: 1 file (~50MB) instead of 365 files (~18GB)
```

### 24.3 Partition Evolution

```
Bronze:  MONTH(cob_dt)  → 12 partitions (one per month)
Silver:  cob_dt (DATE)  → 365 partitions (one per day)

Khi query Silver với WHERE cob_dt = '2023-06-15':
  - Iceberg: chỉ cần read partition '2023-06-15'
  - 1 partition / 365 total = 0.27% data scanned
```

### 24.4 File Size Strategy

```sql
-- Bronze table: target 256MB per file
TBLPROPERTIES ('write.target-file-size-bytes' = '268435456')
-- 78M rows / 12 months = ~6.5M rows/month
-- 6.5M rows × ~300 bytes = ~1.9GB → 8 files per partition
```

---

## Tổng Kết

| Category | Số câu hỏi | Key Takeaways |
|----------|-----------|---------------|
| **Data Format** | 1 | Parquet > CSV for OLAP |
| **Storage** | 1 | Columnar = column projection + compression |
| **Processing** | 2 | Spark for scale, Pandas for small data |
| **Modeling** | 3 | SCD, Fact vs Dimension, Star Schema |
| **Architecture** | 2 | Medallion = separation of concerns |
| **Pipeline** | 3 | Incremental, schema evolution, idempotency |
| **Orchestration** | 2 | Airflow overhead, alternatives |
| **Testing** | 2 | pytest + DQ checks |
| **Iceberg & Catalog** | 2 | Table format + REST catalog |
| **Object Storage** | 1 | MinIO S3-compatible |
| **Query Engine** | 1 | Trino for OLAP, Spark for ETL |
| **Infrastructure** | 3 | Docker Compose, PostgreSQL, Streamlit |
| **Operations** | 3 | Structured logging, ETL flags, partitioning |

**Tổng cộng: 24 câu hỏi phỏng vấn**

---

**Author**: Nguyen Minh Duy
**Date**: 2026-07-30
**Context**: Nexlab Data Engineer Entrance Test — Mentor Q&A Preparation
