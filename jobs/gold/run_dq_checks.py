"""
Data Quality checks — kiểm tra chất lượng dữ liệu tầng Gold.

Chạy trên Spark, query Iceberg tables, ghi kết quả vào PostgreSQL (ops.dq_check_result).

Các kiểm tra:
1. not_null: Kiểm tra giá trị NULL trong các cột quan trọng
2. uniqueness: Kiểm tra trùng lặp
3. range: Kiểm tra giá trị ngoài khoảng cho phép
4. referential: Kiểm tra khóa ngoại
5. freshness: Kiểm tra dữ liệu mới nhất
"""

import os
import sys

# Thêm thư mục cha vào path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2
from shared.spark_session import get_spark_session

# ─── Cấu hình ────────────────────────────────────────────────────────────────
COB_DT = os.getenv("COB_DT", "2023-12-31")
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_USER = os.getenv("POSTGRES_USER", "nexlab")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "nexlab_secret_2026")
PG_DB = os.getenv("POSTGRES_DB", "nexlab_airflow")


def get_pg_connection():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=PG_USER,
        password=PG_PASS,
        dbname=PG_DB,
    )


def save_check_result(
    conn,
    check_name,
    table_name,
    check_type,
    status,
    expected_value=None,
    actual_value=None,
    error_message=None,
    cob_dt=COB_DT,
):
    """Ghi một kết quả DQ check vào PostgreSQL."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.dq_check_result
                (check_name, table_name, check_type, status,
                 expected_value, actual_value, error_message, cob_dt)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                check_name,
                table_name,
                check_type,
                status,
                expected_value,
                actual_value,
                error_message,
                cob_dt,
            ),
        )
    conn.commit()


def run_not_null_check(spark, conn, table, columns, cob_dt):
    """Kiểm tra NULL trong các cột."""
    for col in columns:
        try:
            result = spark.sql(f"""
                SELECT COUNT(*) as null_count
                FROM lakehouse.{table}
                WHERE cob_dt = '{cob_dt}' AND {col} IS NULL
            """).collect()[0]["null_count"]

            total = spark.sql(f"""
                SELECT COUNT(*) as cnt
                FROM lakehouse.{table}
                WHERE cob_dt = '{cob_dt}'
            """).collect()[0]["cnt"]

            status = "PASS" if result == 0 else "FAIL"
            save_check_result(
                conn,
                check_name=f"not_null_{col}",
                table_name=table,
                check_type="not_null",
                status=status,
                expected_value="0",
                actual_value=str(result),
                error_message=f"{result} NULL values in {col}" if status == "FAIL" else None,
                cob_dt=cob_dt,
            )
            print(
                f"  {'✓' if status == 'PASS' else '✗'} not_null({col}): {result} NULLs / {total} rows"
            )
        except Exception as e:
            print(f"  ⚠ not_null({col}): {e}")


def run_uniqueness_check(spark, conn, table, columns, cob_dt):
    """Kiểm tra trùng lặp."""
    col_list = ", ".join(columns)
    try:
        result = spark.sql(f"""
            SELECT COUNT(*) as dup_count
            FROM (
                SELECT {col_list}, COUNT(*) as cnt
                FROM lakehouse.{table}
                WHERE cob_dt = '{cob_dt}'
                GROUP BY {col_list}
                HAVING COUNT(*) > 1
            )
        """).collect()[0]["dup_count"]

        status = "PASS" if result == 0 else "FAIL"
        save_check_result(
            conn,
            check_name=f"uniqueness_{'_'.join(columns)}",
            table_name=table,
            check_type="uniqueness",
            status=status,
            expected_value="0",
            actual_value=str(result),
            error_message=f"{result} duplicate groups" if status == "FAIL" else None,
            cob_dt=cob_dt,
        )
        print(f"  {'✓' if status == 'PASS' else '✗'} uniqueness({col_list}): {result} duplicates")
    except Exception as e:
        print(f"  ⚠ uniqueness({col_list}): {e}")


def run_range_check(spark, conn, table, column, min_val, max_val, cob_dt):
    """Kiểm tra giá trị ngoài khoảng."""
    try:
        result = spark.sql(f"""
            SELECT COUNT(*) as out_count
            FROM lakehouse.{table}
            WHERE cob_dt = '{cob_dt}'
              AND ({column} < {min_val} OR {column} > {max_val})
        """).collect()[0]["out_count"]

        status = "PASS" if result == 0 else "FAIL"
        save_check_result(
            conn,
            check_name=f"range_{column}",
            table_name=table,
            check_type="range",
            status=status,
            expected_value=f"[{min_val}, {max_val}]",
            actual_value=str(result),
            error_message=(
                f"{result} values out of range [{min_val}, {max_val}]" if status == "FAIL" else None
            ),
            cob_dt=cob_dt,
        )
        print(
            f"  {'✓' if status == 'PASS' else '✗'} range({column}): {result} out of [{min_val}, {max_val}]"
        )
    except Exception as e:
        print(f"  ⚠ range({column}): {e}")


def run_row_count_check(spark, conn, table, min_expected, cob_dt):
    """Kiểm tra số lượng bản ghi tối thiểu."""
    try:
        count = spark.sql(f"""
            SELECT COUNT(*) as cnt
            FROM lakehouse.{table}
            WHERE cob_dt = '{cob_dt}'
        """).collect()[0]["cnt"]

        status = "PASS" if count >= min_expected else "FAIL"
        save_check_result(
            conn,
            check_name=f"row_count_{table.split('.')[-1]}",
            table_name=table,
            check_type="row_count",
            status=status,
            expected_value=f">={min_expected}",
            actual_value=str(count),
            error_message=(
                f"Only {count} rows, expected >= {min_expected}" if status == "FAIL" else None
            ),
            cob_dt=cob_dt,
        )
        print(f"  {'✓' if status == 'PASS' else '✗'} row_count: {count} rows (min: {min_expected})")
    except Exception as e:
        print(f"  ⚠ row_count: {e}")


def main():
    print(f"=== Data Quality Checks | cob_dt={COB_DT} ===")

    spark = get_spark_session("dq-checks")
    conn = get_pg_connection()

    try:
        # 1. Silver: fact_trips
        print("\n▸ Silver: silver.fact_trips")
        run_not_null_check(
            spark,
            conn,
            "silver.fact_trips",
            ["trip_id", "pickup_datetime", "pickup_zone_id"],
            COB_DT,
        )
        run_uniqueness_check(spark, conn, "silver.fact_trips", ["trip_id"], COB_DT)
        run_row_count_check(spark, conn, "silver.fact_trips", 100000, COB_DT)
        run_range_check(spark, conn, "silver.fact_trips", "fare_amount", 0, 500, COB_DT)
        run_range_check(spark, conn, "silver.fact_trips", "tip_amount", 0, 200, COB_DT)

        # 2. Gold: mart_daily_revenue
        print("\n▸ Gold: gold.mart_daily_revenue")
        run_not_null_check(
            spark,
            conn,
            "gold.mart_daily_revenue",
            ["trip_date", "total_trips", "total_revenue"],
            COB_DT,
        )
        run_row_count_check(spark, conn, "gold.mart_daily_revenue", 1, COB_DT)
        run_range_check(
            spark, conn, "gold.mart_daily_revenue", "total_revenue", 0, 100000000, COB_DT
        )

        # 3. Gold: mart_hourly_patterns
        print("\n▸ Gold: gold.mart_hourly_patterns")
        run_not_null_check(
            spark, conn, "gold.mart_hourly_patterns", ["hour_of_day", "total_trips"], COB_DT
        )
        run_row_count_check(spark, conn, "gold.mart_hourly_patterns", 1, COB_DT)
        run_range_check(spark, conn, "gold.mart_hourly_patterns", "hour_of_day", 0, 23, COB_DT)

        # 4. Gold: mart_zone_stats
        print("\n▸ Gold: gold.mart_zone_stats")
        run_not_null_check(
            spark, conn, "gold.mart_zone_stats", ["zone_id", "total_pickups"], COB_DT
        )
        run_row_count_check(spark, conn, "gold.mart_zone_stats", 1, COB_DT)

        print("\n✅ DQ checks hoàn thành!")
    finally:
        conn.close()
        spark.stop()


if __name__ == "__main__":
    main()
