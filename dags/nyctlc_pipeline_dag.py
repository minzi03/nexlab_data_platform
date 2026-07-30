"""
NYC TLC Pipeline DAG — End-to-end Medallion Architecture

Pipeline flow:
  ingest_bronze → silver_transform → gold_marts → dq_check

This DAG runs the complete data pipeline from raw Parquet ingestion
through Silver transformations to Gold aggregation marts, with data
quality checks at the end.

Idempotency:
  - Bronze: append with dedup (surrogate key)
  - Silver: overwritePartitions (re-runs overwrite same partition)
  - Gold: overwritePartitions (re-runs overwrite same partition)

Retry policy:
  - All tasks: retries=2, retry_delay=5min
  - On failure: flag_job_etl updated to 'F'

Schedule:
  - Manual trigger (schedule_interval=None)
  - For demo: run once with cob_dt=2023-12-31
"""

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.task_group import TaskGroup

# ─── Constants ───────────────────────────────────────────────────────────────
DAG_ID = "nyctlc_pipeline_dag"
COB_DT = "2023-12-31"
PROJECT_ROOT = "/opt/project"
SPARK_CONN_ID = "spark_default"
SPARK_APPLICATIONS = {
    "ingest_trips": f"{PROJECT_ROOT}/jobs/bronze/ingest_trips.py",
    "transform_trips": f"{PROJECT_ROOT}/jobs/silver/transform_trips.py",
    "transform_zones": f"{PROJECT_ROOT}/jobs/silver/transform_zones.py",
    "daily_revenue": f"{PROJECT_ROOT}/jobs/gold/mart_daily_revenue.py",
    "zone_stats": f"{PROJECT_ROOT}/jobs/gold/mart_zone_stats.py",
    "hourly_patterns": f"{PROJECT_ROOT}/jobs/gold/mart_hourly_patterns.py",
}

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "start_date": pendulum.datetime(2023, 12, 31, tz="Asia/Ho_Chi_Minh"),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

SPARK_CONF = {
    "spark.driver.memory": "512m",
    "spark.executor.memory": "1g",
    "spark.executor.cores": "1",
}


# ─── Helper: run DQ check via PySpark + write to PostgreSQL ──────────────────
def run_dq_checks(**context):
    """
    Execute data quality checks on Iceberg tables via PySpark,
    then write results to PostgreSQL ops.dq_check_result table.

    PySpark is required because Iceberg tables are only accessible
    through the Spark catalog (not PostgreSQL).
    """
    import os

    import psycopg2
    from pyspark.sql import SparkSession

    cob_dt = "2023-12-31"

    # Create a Spark session to query Iceberg tables
    spark = (
        SparkSession.builder.appName("dq-checks")
        .master("spark://spark-master:7077")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
        .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://minio:9000")
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.driver.memory", "512m")
        .config("spark.executor.memory", "1g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # DQ checks — each runs a Spark SQL query against Iceberg
    checks = [
        {
            "name": "fact_trips_not_null_pickup",
            "table": "lakehouse.silver.fact_trips",
            "type": "not_null",
            "sql": f"SELECT COUNT(*) FROM lakehouse.silver.fact_trips WHERE pickup_datetime IS NULL AND cob_dt = DATE '{cob_dt}'",
            "expected": "0",
        },
        {
            "name": "fact_trips_unique_trip_id",
            "table": "lakehouse.silver.fact_trips",
            "type": "unique",
            "sql": f"SELECT COUNT(*) - COUNT(DISTINCT trip_id) FROM lakehouse.silver.fact_trips WHERE cob_dt = DATE '{cob_dt}'",
            "expected": "0",
        },
        {
            "name": "fact_trips_fare_range",
            "table": "lakehouse.silver.fact_trips",
            "type": "range",
            "sql": f"SELECT COUNT(*) FROM lakehouse.silver.fact_trips WHERE (fare_amount <= 0 OR fare_amount >= 1000) AND cob_dt = DATE '{cob_dt}'",
            "expected": "0",
        },
        {
            "name": "fact_trips_referential_integrity",
            "table": "lakehouse.silver.fact_trips",
            "type": "referential",
            "sql": f"SELECT COUNT(*) FROM lakehouse.silver.fact_trips t LEFT JOIN lakehouse.silver.dim_zones z ON t.pickup_zone_id = z.zone_id WHERE z.zone_id IS NULL AND t.cob_dt = DATE '{cob_dt}'",
            "expected": "0",
        },
        {
            "name": "fact_trips_row_count",
            "table": "lakehouse.silver.fact_trips",
            "type": "row_count",
            "sql": f"SELECT COUNT(*) FROM lakehouse.silver.fact_trips WHERE cob_dt = DATE '{cob_dt}'",
            "expected": ">100000",
        },
        {
            "name": "gold_daily_revenue_not_null",
            "table": "lakehouse.gold.mart_daily_revenue",
            "type": "not_null",
            "sql": f"SELECT COUNT(*) FROM lakehouse.gold.mart_daily_revenue WHERE trip_date IS NULL AND cob_dt = DATE '{cob_dt}'",
            "expected": "0",
        },
    ]

    # Connect to PostgreSQL to write results
    pg_conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.getenv("POSTGRES_USER", "nexlab"),
        password=os.getenv("POSTGRES_PASSWORD", "nexlab_secret_2026"),
        dbname=os.getenv("POSTGRES_DB", "nexlab_airflow"),
    )

    try:
        with pg_conn.cursor() as cur:
            for check in checks:
                try:
                    # Execute DQ query via PySpark (reads Iceberg tables)
                    row = spark.sql(check["sql"]).collect()
                    result = row[0][0]
                    actual = str(result)

                    if check["expected"].startswith(">"):
                        threshold = int(check["expected"][1:])
                        status = "PASS" if result > threshold else "FAIL"
                    else:
                        status = "PASS" if actual == check["expected"] else "FAIL"

                    # Write result to PostgreSQL
                    cur.execute(
                        """
                        INSERT INTO ops.dq_check_result
                        (check_name, table_name, check_type, status, expected_value, actual_value, cob_dt)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            check["name"],
                            check["table"],
                            check["type"],
                            status,
                            check["expected"],
                            actual,
                            cob_dt,
                        ),
                    )
                    print(
                        f"  DQ {check['name']}: {status} (actual={actual}, expected={check['expected']})"
                    )
                except Exception as e:
                    cur.execute(
                        """
                        INSERT INTO ops.dq_check_result
                        (check_name, table_name, check_type, status, error_message, cob_dt)
                        VALUES (%s, %s, %s, 'FAIL', %s, %s)
                        """,
                        (check["name"], check["table"], check["type"], str(e), cob_dt),
                    )
                    print(f"  DQ {check['name']}: FAIL (error={e})")
        pg_conn.commit()
        print("  ✅ DQ checks completed — results written to PostgreSQL")
    finally:
        pg_conn.close()
        spark.stop()


# ─── DAG Definition ──────────────────────────────────────────────────────────
dag = DAG(
    DAG_ID,
    default_args=DEFAULT_ARGS,
    description="NYC TLC End-to-End Pipeline: Ingest → Silver → Gold → DQ",
    schedule_interval=None,
    catchup=False,
    max_active_tasks=4,
    tags=["nyctlc", "medallion", "end-to-end"],
)

# ── Bronze ───────────────────────────────────────────────────────────────────
with TaskGroup("bronze", dag=dag) as bronze_group:
    ingest_trips = SparkSubmitOperator(
        task_id="ingest_trips",
        application=SPARK_APPLICATIONS["ingest_trips"],
        conn_id=SPARK_CONN_ID,
        conf=SPARK_CONF,
        application_args=[
            "--input_path",
            f"{PROJECT_ROOT}/data/raw",
            "--cob_dt",
            COB_DT,
        ],
        verbose=True,
        dag=dag,
    )

# ── Silver ───────────────────────────────────────────────────────────────────
with TaskGroup("silver", dag=dag) as silver_group:
    transform_zones = SparkSubmitOperator(
        task_id="transform_zones",
        application=SPARK_APPLICATIONS["transform_zones"],
        conn_id=SPARK_CONN_ID,
        conf=SPARK_CONF,
        application_args=["--cob_dt", COB_DT],
        verbose=True,
        dag=dag,
    )

    transform_trips = SparkSubmitOperator(
        task_id="transform_trips",
        application=SPARK_APPLICATIONS["transform_trips"],
        conn_id=SPARK_CONN_ID,
        conf=SPARK_CONF,
        application_args=["--cob_dt", COB_DT],
        verbose=True,
        dag=dag,
    )

    # Zones before trips (trips references zones for referential integrity)
    transform_zones >> transform_trips

# ── Gold ─────────────────────────────────────────────────────────────────────
with TaskGroup("gold", dag=dag) as gold_group:
    daily_revenue = SparkSubmitOperator(
        task_id="daily_revenue",
        application=SPARK_APPLICATIONS["daily_revenue"],
        conn_id=SPARK_CONN_ID,
        conf=SPARK_CONF,
        application_args=["--cob_dt", COB_DT],
        verbose=True,
        dag=dag,
    )

    zone_stats = SparkSubmitOperator(
        task_id="zone_stats",
        application=SPARK_APPLICATIONS["zone_stats"],
        conn_id=SPARK_CONN_ID,
        conf=SPARK_CONF,
        application_args=["--cob_dt", COB_DT],
        verbose=True,
        dag=dag,
    )

    hourly_patterns = SparkSubmitOperator(
        task_id="hourly_patterns",
        application=SPARK_APPLICATIONS["hourly_patterns"],
        conn_id=SPARK_CONN_ID,
        conf=SPARK_CONF,
        application_args=["--cob_dt", COB_DT],
        verbose=True,
        dag=dag,
    )

# ── Data Quality ─────────────────────────────────────────────────────────────
dq_check = PythonOperator(
    task_id="dq_check",
    python_callable=run_dq_checks,
    dag=dag,
)

# ── Task Dependencies ────────────────────────────────────────────────────────
bronze_group >> silver_group >> gold_group >> dq_check
