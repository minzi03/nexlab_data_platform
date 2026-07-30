"""
Operations utilities — ETL flag management and pipeline audit logging.

Uses PostgreSQL (ops schema) to track DAG runs and enable
cross-DAG dependency management via SqlSensor.
"""

import os
import psycopg2
from datetime import datetime


def get_pg_connection():
    """Get a PostgreSQL connection for ops metadata."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.getenv("POSTGRES_USER", "nexlab"),
        password=os.getenv("POSTGRES_PASSWORD", "nexlab_secret_2026"),
        dbname=os.getenv("POSTGRES_DB", "nexlab_airflow"),
    )


def set_flag(job_name: str, layer: str, status: str, cob_dt: str):
    """
    Write an ETL flag for a DAG run.

    Args:
        job_name: Name of the DAG/job
        layer: ETL layer (bronze, silver, gold)
        status: 'R' (Running), 'S' (Success), 'F' (Failed)
        cob_dt: Business date (YYYY-MM-DD)
    """
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ops.flag_job_etl (job_name, layer, status, cob_dt)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (job_name, layer, cob_dt)
                DO UPDATE SET status = %s, created_at = NOW()
                """,
                (job_name, layer, status, cob_dt, status),
            )
        conn.commit()
    finally:
        conn.close()


def log_pipeline_run(
    dag_id: str,
    run_id: str,
    status: str,
    records_processed: int = 0,
    error_message: str = None,
):
    """Log a pipeline run to the audit table."""
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            if status == "RUNNING":
                cur.execute(
                    """
                    INSERT INTO ops.pipeline_runs (dag_id, run_id, status)
                    VALUES (%s, %s, %s)
                    RETURNING id
                    """,
                    (dag_id, run_id, status),
                )
                run_id_db = cur.fetchone()[0]
            else:
                cur.execute(
                    """
                    UPDATE ops.pipeline_runs
                    SET status = %s, records_processed = %s,
                        completed_at = NOW(),
                        duration_seconds = EXTRACT(EPOCH FROM (NOW() - started_at)),
                        error_message = %s
                    WHERE dag_id = %s AND run_id = %s AND status = 'RUNNING'
                    """,
                    (status, records_processed, error_message, dag_id, run_id),
                )
                run_id_db = None
        conn.commit()
        return run_id_db
    finally:
        conn.close()
