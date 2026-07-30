# Nội Dung Trình Bày — NYC TLC Trip Data Lakehouse

**Thời gian:** 20 phút trình bày + 15 phút Q&A
**Template:** Nexlab_Slide_Template_2026.pptx

---

## Slide 1: Cover

```
NEXLAB TECHNOLOGY
NYC TLC TRIP DATA LAKEHOUSE
Hệ thống Lakehouse end-to-end phân tích dữ liệu taxi NYC
End-to-end data platform for NYC taxi trip analytics
2026 · INTERNAL
```

---

## Slide 2: Mục lục

```
01 Tổng quan dự án
02 Kiến trúc & Tech Stack
03 Mô hình dữ liệu
04 Pipeline ETL
05 Data Quality & Observability
06 Dashboard & Demo
07 Trade-offs & Kết luận
```

---

## Slide 3: Section 01 — Tổng quan dự án

```
01
TỔNG QUAN DỰ ÁN
Project Overview
```

---

## Slide 4: Bài toán kinh doanh

```
BÀI TOÁN KINH DOANH
Business Problem

Các hãng taxi NYC cần phân tích:
• Xu hướng doanh thu theo thời gian
• Hiệu suất theo khu vực
• Nhu cầu theo giờ trong ngày

Dữ liệu: 78M+ records, 12 tháng, NYC TLC Yellow Taxi
```

---

## Slide 5: Key Metrics

```
SỐ LIỆU · KEY METRICS

78M+
Tổng records
TOTAL RECORDS

7
Iceberg tables
TABLES

18
DQ checks
QUALITY CHECKS

27'
Pipeline runtime
FULL YEAR
```

---

## Slide 6: Section 02 — Kiến trúc & Tech Stack

```
02
KIẾN TRÚC & TECH STACK
Architecture & Tech Stack
```

---

## Slide 7: Kiến trúc tổng quan

```
SƠ ĐỒ · DIAGRAM

Medallion Architecture
Bronze → Silver → Gold

┌─────────────────────────────────────────────────┐
│  MinIO → Spark → Iceberg Lakehouse              │
│  PostgreSQL (metadata) + Trino (queries)        │
│  Airflow (orchestration) + Streamlit (dashboard)│
└─────────────────────────────────────────────────┘
```

---

## Slide 8: Tech Stack

```
TECH STACK

Distributed Engine:    Apache Spark 3.5
Lakehouse Format:      Apache Iceberg 1.4.3
Object Storage:        MinIO (S3-compatible)
Query Engine:          Trino 435
Orchestration:         Apache Airflow 2.10
Serving Layer:         Streamlit (EN/VI)
Metadata Store:        PostgreSQL 15
```

---

## Slide 9: Tại sao chọn Spark + Iceberg

```
SO SÁNH · TWO COLUMN

TẠI SAO CHỌN SPARK                TẠI SAO CHỌN ICEBERG
─────────────────────              ─────────────────────
• Industry-standard                • Open format
• Native Iceberg support           • Schema evolution
• PySpark API                      • Time travel
• Scale horizontally               • REST catalog
• Large community                  • Hidden partitioning
```

---

## Slide 10: Section 03 — Mô hình dữ liệu

```
03
MÔ HÌNH DỮ LIỆU
Data Model
```

---

## Slide 11: Star Schema

```
SƠ ĐỒ · DIAGRAM

Star Schema

                    dim_zones
                   (zone_id PK)
                        │
    ┌───────────────────┼───────────────────┐
    ▼                   ▼                   ▼
fact_trips         fact_trips          fact_trips
    │
    ├──▶ mart_daily_revenue
    ├──▶ mart_hourly_patterns
    └──▶ mart_zone_stats
```

---

## Slide 12: Data Layer Summary

```
SỐ LIỆU · KEY METRICS

BRONZE                SILVER                GOLD
──────────────        ──────────────        ──────────────
yellow_trips          fact_trips            daily_revenue
78M rows              74M rows              747 rows

taxi_zones            dim_zones             hourly_patterns
265 rows              265 rows              17,610 rows

                                          zone_stats
                                          6,328 rows
```

---

## Slide 13: Section 04 — Pipeline ETL

```
04
PIPELINE ETL
Pipeline Design
```

---

## Slide 14: DAG Structure

```
SƠ ĐỒ · DIAGRAM

Airflow DAG: nyctlc_pipeline_dag

BRONZE ────────────────────────────────┐
└── bronze_ingest_trips        ✅      │
                                      │
SILVER ────────────────────────────────┤
├── silver_transform_zones     ✅      │
└── silver_transform_trips     ✅      │
                                      │
GOLD ──────────────────────────────────┤
├── gold_daily_revenue         ✅      │
├── gold_hourly_patterns       ✅      │
└── gold_zone_stats            ✅      │
                                      │
DATA QUALITY ─────────────────────────┘
└── run_dq_checks              ✅
```

---

## Slide 15: Idempotency & Failure Handling

```
SO SÁNH · TWO COLUMN

IDEMPOTENCY                    FAILURE HANDLING
─────────────                  ─────────────────
Bronze: Append                 Retry: 2 times, 5-min delay
Silver: overwritePartitions    Flag tracking (R/S/F)
Gold: overwritePartitions      DQ quarantine
Partition by cob_dt            Airflow email alerting
```

---

## Slide 16: Section 05 — Data Quality & Observability

```
05
DATA QUALITY & OBSERVABILITY
Quality Framework
```

---

## Slide 17: DQ Checks

```
DATA QUALITY — 18 CHECKS

Check Type        Count    Status
──────────────    ─────    ──────
not_null          9        ✅ PASS
uniqueness        1        ❌ FAIL (95 dupes)
row_count         4        ✅ PASS
range             4        ❌ FAIL (outliers)
──────────────    ─────    ──────
TOTAL             18       15 PASS / 3 FAIL
```

---

## Slide 18: Observability

```
OBSERVABILITY — 3 METRICS

1. Job Duration
   • structlog timestamp at start/end
   • Tracked per pipeline stage

2. Records Processed
   • Count at each transformation
   • Volume monitoring

3. DQ Pass Rate
   • % of checks passing
   • Quality trending
```

---

## Slide 19: Section 06 — Dashboard & Demo

```
06
DASHBOARD & DEMO
Serving Layer
```

---

## Slide 20: Dashboard Features

```
DASHBOARD — STREAMLIT

🌐 Song ngữ (EN/VI)
📊 4 KPI Cards
📈 Q1: Xu hướng doanh thu (dual-axis)
🗺️ Q2: Doanh thu khu vực (bar + scatter)
⏰ Q3: Nhu cầu theo giờ (bar + line)
✅ Data Quality Status

URL: http://localhost:8501
```

---

## Slide 21: KPI Summary

```
SỐ LIỆU · KEY METRICS

74,524,087          $1,880,695,082       $17.59           $3.12
Tổng chuyến đi     Tổng doanh thu       Giá vé TB        Tiền boa TB
TOTAL TRIPS        TOTAL REVENUE        AVG FARE         AVG TIP
```

---

## Slide 22: Trino Query Demo

```
TRINO QUERY — TOP 5 ZONES

JFK Airport               $212,033,699
LaGuardia Airport         $90,257,715
Midtown Center            $47,505,935
Times Sq/Theatre District $41,098,700
Upper East Side South     $40,947,412

Query chạy trên Trino → Iceberg Gold layer
Không có data caching, live query
```

---

## Slide 23: Section 07 — Trade-offs & Kết luận

```
07
TRADE-OFFS & KẾT LUẬN
Conclusion
```

---

## Slide 24: Trade-offs

```
SO SÁNH · TWO COLUMN

CURRENT STATE                    FUTURE IMPROVEMENT
──────────────                   ───────────────────
1 Spark worker (27min)           4+ workers (<10min)
Manual trigger                   Cron schedule
Batch only                       Kafka streaming
Local deployment                 Cloud (GCP/AWS)
overwritePartitions              MERGE incremental
```

---

## Slide 25: Kết luận

```
KẾT LUẬN

✅ 78M+ records processed successfully
✅ 7 Iceberg tables (Medallion Architecture)
✅ 18 DQ checks (83.3% pass rate)
✅ Dashboard EN/VI with 3 business questions
✅ CI/CD pipeline (lint + test + docker)
✅ Full documentation (design + runbook)

Hệ thống demonstrate engineering judgment
thông qua đúng tech stack, partition strategy,
idempotency, và observable pipeline.
```

---

## Slide 26: Q&A

```
CÂU HỎI & TRẢ LỜI
Questions & Answers

Cảm ơn!
Thank you!

nexlab.tech · hello@nexlab.tech
Ho Chi Minh City, Vietnam
```

---

## Slide 27: Closing

```
Built with care. Used with discipline.

NYC TLC Trip Data Lakehouse
Hệ thống Lakehouse end-to-end phân tích dữ liệu taxi NYC

nexlab.tech · hello@nexlab.tech
Ho Chi Minh City, Vietnam
```

---

## Thời gian trình bày

| Section | Thời gian | Nội dung |
|---|---|---|
| Slide 1-5 | 3 phút | Tổng quan dự án |
| Slide 6-9 | 4 phút | Kiến trúc & Tech Stack |
| Slide 10-12 | 3 phút | Mô hình dữ liệu |
| Slide 13-15 | 3 phút | Pipeline ETL |
| Slide 16-18 | 3 phút | Data Quality & Observability |
| Slide 19-22 | 3 phút | Dashboard & Demo |
| Slide 23-27 | 1 phút | Trade-offs & Kết luận |
| **Tổng** | **20 phút** | |

---

## Câu hỏi Q&A dự kiến

| # | Câu hỏi | Trả lời |
|---|---|---|
| 1 | Tại sao chọn partition key là `cob_dt`? | Query pattern chính là theo ngày; partition pruning giảm scan volume |
| 2 | Nếu upstream schema thay đổi? | Iceberg schema evolution; Spark sẽ auto-detect new columns |
| 3 | Điều gì xảy ra ở 10x scale? | Thêm Spark workers; chuyển sang distributed MinIO; thêm Trino workers |
| 4 | Ước tính chi phí mỗi lần chạy? | Local: $0; Cloud (GCP): ~$5-10/run với preemptible instances |
| 5 | Tại sao dùng SHA-256 cho trip_id? | Deterministic, reproducible, không phụ thuộc vào auto-increment |
| 6 | Tại sao không dùng MERGE cho Silver? | OverwritePartitions đơn giản hơn, đủ cho batch pipeline hiện tại |
