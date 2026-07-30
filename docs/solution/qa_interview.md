# 🎤 Câu Hỏi Phỏng Vấn — Mentor Q&A

> Danh sách câu hỏi và trả lời mô phỏng buổi phỏng vấn hướng dẫn (mentoring session)
> NYC TLC Trip Data Lakehouse — Nexlab Data Engineer Entrance Test

---

## Mục Lục

1. [Data Format — Parquet vs CSV](#1-tại-sao-sử-dụng-parquet-thay-vì-csv)
2. [Columnar Storage & OLAP](#2-tại-sao-columnar-là-tối-ưu-cho-olap)
3. [Spark vs Pandas vs Polars](#3-spark-vs-pandas-vs-polars)
4. [Slowly Changing Dimension (SCD)](#4-slowly-changing-dimension-scd)
5. [Incremental Processing](#5-xử-lý-dữ-liệu-mới增量增量)
6. [Schema Evolution](#6-schema-evolution)
7. [Medallion Architecture](#7-medallion-architecture)
8. [Fact vs Dimension](#8-fact-vs-dimension)
9. [Visualization & Business Questions](#9-visualization--business-questions)
10. [Airflow & Orchestration](#10-airflow--orchestration)
11. [CI/CD Pipeline](#11-cicd-pipeline)
12. [Testing & Data Quality](#12-testing--data-quality)
13. [Câu Hỏi Liên Quan Dự Án](#13-câu-hỏi-liên-quan-dự-án)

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
| **Project-specific** | 5 | Spark config, MinIO, PostgreSQL, Trino, Dashboard |

---

**Author**: Nguyen Minh Duy
**Date**: 2026-07-30
**Context**: Nexlab Data Engineer Entrance Test — Mentor Q&A Preparation
