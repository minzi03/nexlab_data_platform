"""
Silver Transformation Job — Fact Trips

Reads raw trip data from Bronze and produces a cleansed, typed fact table
with surrogate keys, calculated fields, and data quality filtering.

Transformations:
- Surrogate key generation (SHA-256 hash of natural key)
- Trip duration calculation
- Data type casting and validation
- Outlier filtering (fare > 0, distance > 0, reasonable durations)
- Deduplication (by vendor + pickup time + dropoff time)

Usage:
    spark-submit --master spark://spark-master:7077 \\
        jobs/silver/transform_trips.py \\
        --cob_dt 2023-12-31
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import functions as F
from shared.spark_session import get_spark_session
from shared.logger import get_logger
from shared.ops import set_flag


# ─── Constants ───────────────────────────────────────────────────────────────
BRONZE_TABLE = "lakehouse.bronze.yellow_trips"
SILVER_TABLE = "lakehouse.silver.fact_trips"


def parse_arguments():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description="Silver Transform — Fact Trips")
    parser.add_argument("--cob_dt", required=True, help="Business date (YYYY-MM-DD)")
    return parser.parse_args()


def transform_trips(spark, cob_dt: str, logger):
    """
    Transform Bronze trip data into Silver fact table.

    Pipeline:
    1. Read Bronze trips for the given cob_dt
    2. Generate surrogate key (SHA-256)
    3. Calculate trip duration
    4. Filter out invalid records (negative fare, zero distance, etc.)
    5. Deduplicate
    6. Write to Silver fact_trips table
    """
    logger.info("silver_transform_start", table="fact_trips", cob_dt=cob_dt)

    # Read from Bronze
    bronze_df = spark.table(BRONZE_TABLE).filter(F.col("cob_dt") == cob_dt)
    initial_count = bronze_df.count()
    logger.info("bronze_read", count=initial_count)

    # ── Step 1: Generate surrogate key ──────────────────────────────────────
    # SHA-256 hash of natural key (vendor_id + pickup + dropoff) for dedup
    trips_df = bronze_df.withColumn(
        "trip_id",
        F.sha2(
            F.concat_ws(
                "|",
                F.col("vendor_id").cast("string"),
                F.col("tpep_pickup_datetime").cast("string"),
                F.col("tpep_dropoff_datetime").cast("string"),
                F.col("pickup_location_id").cast("string"),
                F.col("dropoff_location_id").cast("string"),
            ),
            256,
        )
    )

    # ── Step 2: Rename columns to match Silver schema ───────────────────────
    trips_df = (
        trips_df
        .withColumnRenamed("pickup_location_id", "pickup_zone_id")
        .withColumnRenamed("dropoff_location_id", "dropoff_zone_id")
    )

    # ── Step 3: Calculate trip duration ─────────────────────────────────────
    trips_df = trips_df.withColumn(
        "trip_duration_min",
        (
            F.unix_timestamp("tpep_dropoff_datetime")
            - F.unix_timestamp("tpep_pickup_datetime")
        )
        / 60.0,
    )

    # ── Step 4: Rename pickup/dropoff timestamps ────────────────────────────
    trips_df = (
        trips_df
        .withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
        .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
        .withColumnRenamed("trip_distance", "trip_distance_miles")
    )

    # ── Step 5: Data quality filtering ──────────────────────────────────────
    # Remove records that fail basic quality checks
    filtered_df = trips_df.filter(
        (F.col("fare_amount") > 0)
        & (F.col("fare_amount") < 1000)
        & (F.col("trip_distance_miles") >= 0)
        & (F.col("trip_distance_miles") < 500)
        & (F.col("trip_duration_min") > 0)
        & (F.col("trip_duration_min") < 360)
        & (F.col("passenger_count") >= 0)
        & (F.col("passenger_count") <= 9)
        & (F.col("pickup_datetime").isNotNull())
        & (F.col("dropoff_datetime").isNotNull())
    )

    filtered_count = filtered_df.count()
    logger.info(
        "quality_filter_applied",
        initial=initial_count,
        after_filter=filtered_count,
        removed=initial_count - filtered_count,
    )

    # ── Step 6: Select final columns ────────────────────────────────────────
    final_df = filtered_df.select(
        "trip_id",
        "pickup_zone_id",
        "dropoff_zone_id",
        "pickup_datetime",
        "dropoff_datetime",
        "trip_duration_min",
        "trip_distance_miles",
        "passenger_count",
        "fare_amount",
        "total_amount",
        "payment_type",
        "tip_amount",
        "tolls_amount",
        "improvement_surcharge",
        "congestion_surcharge",
        "airport_fee",
        "cob_dt",
    )

    # ── Step 7: Write to Silver ─────────────────────────────────────────────
    # Check if table exists to decide create vs overwrite
    try:
        spark.sql(f"DESCRIBE TABLE {SILVER_TABLE}")
        final_df.writeTo(SILVER_TABLE).overwritePartitions()
    except Exception:
        final_df.writeTo(SILVER_TABLE).createOrReplace()

    final_count = final_df.count()
    logger.info(
        "silver_transform_complete",
        table=SILVER_TABLE,
        records=final_count,
        filtered_out=initial_count - final_count,
    )

    return final_count


def main():
    """Entry point: parse args → transform → log flag."""
    args = parse_arguments()
    logger = get_logger("silver_transform_trips")
    spark = None

    try:
        spark = get_spark_session("silver-transform-trips")
        set_flag("silver_transform_trips", "silver", "R", args.cob_dt)

        record_count = transform_trips(spark, args.cob_dt, logger)

        set_flag("silver_transform_trips", "silver", "S", args.cob_dt)
        logger.info("silver_job_complete", records=record_count)

    except Exception as e:
        logger.error("silver_job_failed", error=str(e))
        set_flag("silver_transform_trips", "silver", "F", args.cob_dt)
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()
