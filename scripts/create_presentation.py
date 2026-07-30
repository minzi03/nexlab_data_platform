"""
Tạo PowerPoint presentation từ template Nexlab
NYC TLC Trip Data Lakehouse — Bài test nhập môn Nexlab Data Engineer
"""

import sys
sys.stdout.reconfigure(encoding='utf-8')

from pptx import Presentation
from pptx.util import Inches, Pt
from copy import deepcopy


def create_presentation():
    # Load template
    prs = Presentation('docs/task/Nexlab_Slide_Template_2026.pptx')

    # Get slide layouts
    layouts = {}
    for layout in prs.slide_layouts:
        layouts[layout.name] = layout

    print(f"Available layouts: {list(layouts.keys())}")

    # Remove existing slides (keep template layouts)
    while len(prs.slides) > 0:
        rId = prs.slides._sldIdLst[0].get('{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id')
        if rId:
            prs.part.drop_rel(rId)
        prs.slides._sldIdLst.remove(prs.slides._sldIdLst[0])

    # === SLIDE 1: COVER ===
    slide = prs.slides.add_slide(layouts['COVER_DARK'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:  # First text placeholder
            shape.text = "NEXLAB TECHNOLOGY"
        elif shape.placeholder_format.idx == 1:  # Second text placeholder
            shape.text = "NYC TLC TRIP DATA LAKEHOUSE"
        elif shape.placeholder_format.idx == 2:  # Third text placeholder
            shape.text = "Hệ thống Lakehouse end-to-end phân tích dữ liệu taxi NYC\nEnd-to-end data platform for NYC taxi trip analytics"
        elif shape.placeholder_format.idx == 3:  # Fourth text placeholder
            shape.text = "Nguyen Minh Duy · 2026 · INTERNAL"

    # === SLIDE 2: SECTION 01 - TONG QUAN ===
    slide = prs.slides.add_slide(layouts['SECTION_DIVIDER'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "01"
        elif shape.placeholder_format.idx == 1:
            shape.text = "TỔNG QUAN DỰ ÁN"
        elif shape.placeholder_format.idx == 2:
            shape.text = "Project Overview\nBài toán kinh doanh và phạm vi dự án"

    # === SLIDE 3: BAI TOAN KINH DOANH ===
    slide = prs.slides.add_slide(layouts['TITLE_BODY'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "BÀI TOÁN KINH DOANH\nBusiness Problem"

    # Find body text placeholder
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 1:
            shape.text = (
                "Vấn đề:\n"
                "• Các hãng taxi NYC cần phân tích xu hướng doanh thu, hiệu suất khu vực, nhu cầu theo giờ\n"
                "• Dữ liệu thô được publish hàng tháng bởi NYC TLC nhưng không có analytics layer\n"
                "• Phải download và join nhiều datasets thủ công\n\n"
                "Giải pháp:\n"
                "• Xây dựng hệ thống Lakehouse end-to-end với Medallion Architecture\n"
                "• 78M+ records xử lý qua Bronze → Silver → Gold\n"
                "• Dashboard trực quan hóa 3 câu hỏi kinh doanh chính"
            )

    # === SLIDE 4: KEY METRICS ===
    slide = prs.slides.add_slide(layouts['FOUR_METRICS'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "SỐ LIỆU · KEY METRICS\nDữ liệu và kết quả đạt được"

    # Find metric placeholders
    metrics = [
        ("78M+", "Tổng records\nTOTAL RECORDS"),
        ("7", "Iceberg tables\nTABLES"),
        ("18", "DQ checks\nQUALITY CHECKS"),
        ("27'", "Pipeline runtime\nFULL YEAR")
    ]

    metric_idx = 1
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == metric_idx:
            if metric_idx <= 4:
                shape.text = metrics[metric_idx - 1][0]
            metric_idx += 1
        elif shape.placeholder_format.idx == metric_idx:
            if metric_idx <= 5:
                shape.text = metrics[metric_idx - 2][1]
            metric_idx += 1

    # === SLIDE 5: SECTION 02 - KIEN TRUC ===
    slide = prs.slides.add_slide(layouts['SECTION_DIVIDER'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "02"
        elif shape.placeholder_format.idx == 1:
            shape.text = "KIẾN TRÚC & TECH STACK"
        elif shape.placeholder_format.idx == 2:
            shape.text = "Architecture & Tech Stack\nLựa chọn công nghệ và lý do"

    # === SLIDE 6: ARCHITECTURE DIAGRAM ===
    slide = prs.slides.add_slide(layouts['IMAGE_DIAGRAM'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "SƠ ĐỒ · DIAGRAM\nKiến trúc tổng quan Medallion Architecture"

    # === SLIDE 7: TECH STACK (Two Column) ===
    slide = prs.slides.add_slide(layouts['TWO_COLUMN'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "TECH STACK\nLựa chọn công nghệ"
        elif shape.placeholder_format.idx == 1:
            shape.text = (
                "TẠI SAO CHỌN\n"
                "─────────────\n"
                "• Spark 3.5: Industry-standard, native Iceberg\n"
                "• Iceberg 1.4.3: Open format, schema evolution\n"
                "• MinIO: S3-compatible, lightweight\n"
                "• Trino 435: Fast OLAP queries\n"
                "• Airflow 2.10: Mature orchestration\n"
                "• Streamlit: Rapid prototyping"
            )
        elif shape.placeholder_format.idx == 2:
            shape.text = (
                "ALTERNATIVES ĐÃ LOẠI\n"
                "─────────────────\n"
                "• Pandas: Single-node, không xử lý 78M rows\n"
                "• Delta Lake: Cần Databricks license\n"
                "• Flink: Overkill cho batch processing\n"
                "• Superset: Setup phức tạp hơn Streamlit\n"
                "• Dagster: Ecosystem nhỏ hơn Airflow"
            )

    # === SLIDE 8: SECTION 03 - MO HINH DU LIEU ===
    slide = prs.slides.add_slide(layouts['SECTION_DIVIDER'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "03"
        elif shape.placeholder_format.idx == 1:
            shape.text = "MÔ HÌNH DỮ LIỆU"
        elif shape.placeholder_format.idx == 2:
            shape.text = "Data Model\nStar Schema với Fact + Dimension tables"

    # === SLIDE 9: DATA LAYER SUMMARY ===
    slide = prs.slides.add_slide(layouts['FOUR_METRICS'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "DATA LAYER SUMMARY\nKết quả từng lớp dữ liệu"

    metrics = [
        ("78M rows", "BRONZE\nyellow_trips"),
        ("74M rows", "SILVER\nfact_trips"),
        ("747 rows", "GOLD\ndaily_revenue"),
        ("6,328 rows", "GOLD\nzone_stats")
    ]

    metric_idx = 1
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == metric_idx:
            if metric_idx <= 4:
                shape.text = metrics[metric_idx - 1][0]
            metric_idx += 1
        elif shape.placeholder_format.idx == metric_idx:
            if metric_idx <= 5:
                shape.text = metrics[metric_idx - 2][1]
            metric_idx += 1

    # === SLIDE 10: SECTION 04 - PIPELINE ===
    slide = prs.slides.add_slide(layouts['SECTION_DIVIDER'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "04"
        elif shape.placeholder_format.idx == 1:
            shape.text = "PIPELINE ETL"
        elif shape.placeholder_format.idx == 2:
            shape.text = "Pipeline Design\nAirflow DAG với 7 tasks"

    # === SLIDE 11: DAG STRUCTURE ===
    slide = prs.slides.add_slide(layouts['TITLE_BODY'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "DAG STRUCTURE\nAirflow DAG: nyctlc_pipeline_dag"

    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 1:
            shape.text = (
                "BRONZE ────────────────────────────────\n"
                "└── bronze_ingest_trips            ✅\n\n"
                "SILVER ────────────────────────────────\n"
                "├── silver_transform_zones         ✅\n"
                "└── silver_transform_trips         ✅\n\n"
                "GOLD ──────────────────────────────────\n"
                "├── gold_daily_revenue             ✅\n"
                "├── gold_hourly_patterns           ✅\n"
                "└── gold_zone_stats                ✅\n\n"
                "DATA QUALITY ──────────────────────────\n"
                "└── run_dq_checks                  ✅"
            )

    # === SLIDE 12: IDEMPOTENCY ===
    slide = prs.slides.add_slide(layouts['TWO_COLUMN'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "IDEMPOTENCY & FAILURE HANDLING\nĐảm bảo chạy lại không bị duplicate"
        elif shape.placeholder_format.idx == 1:
            shape.text = (
                "IDEMPOTENCY\n"
                "─────────────\n"
                "• Bronze: Append (createOrReplace lần đầu)\n"
                "• Silver: overwritePartitions\n"
                "• Gold: overwritePartitions\n"
                "• Partition by cob_dt"
            )
        elif shape.placeholder_format.idx == 2:
            shape.text = (
                "FAILURE HANDLING\n"
                "─────────────────\n"
                "• Retry: 2 times, 5-min delay\n"
                "• Flag tracking: R/S/F status\n"
                "• DQ quarantine: Log to PostgreSQL\n"
                "• Airflow email alerting"
            )

    # === SLIDE 13: SECTION 05 - DATA QUALITY ===
    slide = prs.slides.add_slide(layouts['SECTION_DIVIDER'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "05"
        elif shape.placeholder_format.idx == 1:
            shape.text = "DATA QUALITY & OBSERVABILITY"
        elif shape.placeholder_format.idx == 2:
            shape.text = "Quality Framework\n18 DQ checks + 3 observability metrics"

    # === SLIDE 14: DQ CHECKS ===
    slide = prs.slides.add_slide(layouts['TITLE_BODY'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "DATA QUALITY — 18 CHECKS\nKiểm tra chất lượng dữ liệu"

    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 1:
            shape.text = (
                "Check Type        Count    Status\n"
                "──────────────    ─────    ──────\n"
                "not_null          9        ✅ PASS\n"
                "uniqueness        1        ❌ FAIL (95 dupes)\n"
                "row_count         4        ✅ PASS\n"
                "range             4        ❌ FAIL (outliers)\n"
                "──────────────    ─────    ──────\n"
                "TOTAL             18       15 PASS / 3 FAIL\n\n"
                "Failure Behavior:\n"
                "• PASS: Log info, pipeline continues\n"
                "• FAIL: Log to PostgreSQL, dashboard shows warning\n"
                "• Không block downstream"
            )

    # === SLIDE 15: OBSERVABILITY ===
    slide = prs.slides.add_slide(layouts['THREE_CARDS'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "OBSERVABILITY · 3 METRICS\nTheo dõi pipeline"

    # Find card placeholders
    card_idx = 2
    cards = [
        ("Job Duration", "structlog timestamp at start/end\nTracked per pipeline stage"),
        ("Records Processed", "Count at each transformation\nVolume monitoring"),
        ("DQ Pass Rate", "% of checks passing\nQuality trending")
    ]

    for shape in slide.placeholders:
        if shape.placeholder_format.idx == card_idx and card_idx <= 7:
            card_num = (card_idx - 2) // 2
            if card_num < 3:
                if card_idx % 2 == 0:
                    shape.text = cards[card_num][0]
                else:
                    shape.text = cards[card_num][1]
            card_idx += 1

    # === SLIDE 16: SECTION 06 - DASHBOARD ===
    slide = prs.slides.add_slide(layouts['SECTION_DIVIDER'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "06"
        elif shape.placeholder_format.idx == 1:
            shape.text = "DASHBOARD & DEMO"
        elif shape.placeholder_format.idx == 2:
            shape.text = "Serving Layer\nStreamlit Dashboard EN/VI"

    # === SLIDE 17: DASHBOARD FEATURES ===
    slide = prs.slides.add_slide(layouts['TITLE_BODY'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "DASHBOARD — STREAMLIT\nhttp://localhost:8501"

    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 1:
            shape.text = (
                "Tính năng:\n"
                "🌐 Song ngữ (English / Vietnamese)\n"
                "📊 4 KPI Cards: Trips, Revenue, Fare, Tip\n"
                "📈 Q1: Xu hướng doanh thu (dual-axis chart)\n"
                "🗺️ Q2: Doanh thu khu vực (bar + scatter)\n"
                "⏰ Q3: Nhu cầu theo giờ (bar + line)\n"
                "✅ Data Quality Status\n\n"
                "Kết nối:\n"
                "• Trino → Gold layer (live query, không cache)\n"
                "• PostgreSQL → DQ results"
            )

    # === SLIDE 18: KPI SUMMARY ===
    slide = prs.slides.add_slide(layouts['FOUR_METRICS'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "KPI SUMMARY\nKết quả hiển thị trên dashboard"

    metrics = [
        ("74,524,087", "Tổng chuyến đi\nTOTAL TRIPS"),
        ("$1.88B", "Tổng doanh thu\nTOTAL REVENUE"),
        ("$17.59", "Giá vé TB\nAVG FARE"),
        ("$3.12", "Tiền boa TB\nAVG TIP")
    ]

    metric_idx = 1
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == metric_idx:
            if metric_idx <= 4:
                shape.text = metrics[metric_idx - 1][0]
            metric_idx += 1
        elif shape.placeholder_format.idx == metric_idx:
            if metric_idx <= 5:
                shape.text = metrics[metric_idx - 2][1]
            metric_idx += 1

    # === SLIDE 19: SECTION 07 - TRADE-OFFS ===
    slide = prs.slides.add_slide(layouts['SECTION_DIVIDER'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "07"
        elif shape.placeholder_format.idx == 1:
            shape.text = "TRADE-OFFS & KẾT LUẬN"
        elif shape.placeholder_format.idx == 2:
            shape.text = "Conclusion\nNhững quyết định kỹ thuật và hướng cải thiện"

    # === SLIDE 20: TRADE-OFFS ===
    slide = prs.slides.add_slide(layouts['TWO_COLUMN'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "TRADE-OFFS\nNhững quyết định kỹ thuật"
        elif shape.placeholder_format.idx == 1:
            shape.text = (
                "CURRENT STATE\n"
                "──────────────\n"
                "• 1 Spark worker (27min)\n"
                "• Manual trigger only\n"
                "• Batch processing only\n"
                "• Local deployment\n"
                "• overwritePartitions"
            )
        elif shape.placeholder_format.idx == 2:
            shape.text = (
                "FUTURE IMPROVEMENT\n"
                "──────────────────\n"
                "• 4+ workers (<10min)\n"
                "• Cron schedule\n"
                "• Kafka streaming\n"
                "• Cloud deployment\n"
                "• MERGE incremental"
            )

    # === SLIDE 21: KET LUAN ===
    slide = prs.slides.add_slide(layouts['TITLE_BODY'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "KẾT LUẬN\nSummary"

    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 1:
            shape.text = (
                "✅ 78M+ records processed successfully\n"
                "✅ 7 Iceberg tables (Medallion Architecture)\n"
                "✅ 18 DQ checks (83.3% pass rate)\n"
                "✅ Dashboard EN/VI with 3 business questions\n"
                "✅ CI/CD pipeline (lint + test + docker)\n"
                "✅ Full documentation (design + runbook)\n\n"
                "Hệ thống demonstrate engineering judgment:\n"
                "• Đúng tech stack cho bài toán\n"
                "• Partition strategy hợp lý\n"
                "• Idempotency và failure handling\n"
                "• Observable pipeline với structured logging"
            )

    # === SLIDE 22: CLOSING ===
    slide = prs.slides.add_slide(layouts['CLOSING_DARK'])
    for shape in slide.placeholders:
        if shape.placeholder_format.idx == 0:
            shape.text = "CẢM ƠN!\nThank you!"
        elif shape.placeholder_format.idx == 1:
            shape.text = "NYC TLC Trip Data Lakehouse\nHệ thống Lakehouse end-to-end phân tích dữ liệu taxi NYC"
        elif shape.placeholder_format.idx == 2:
            shape.text = "nexlab.tech · hello@nexlab.tech · Ho Chi Minh City, Vietnam"

    # Save presentation
    output_path = 'docs/solution/NYC_TLC_Presentation.pptx'
    prs.save(output_path)
    print(f"Presentation saved to: {output_path}")
    print(f"Total slides: {len(prs.slides)}")


if __name__ == "__main__":
    create_presentation()
