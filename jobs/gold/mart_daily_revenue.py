"""
Gold Mart — Daily Revenue Trends

Aggregates Silver fact_trips into daily-level metrics:
- Total trips per day
- Total revenue, average fare, average tip
- Average trip distance and duration
- Unique pickup zones

Usage:
    spark-submit --master spark://spark-master:7077 \\
        jobs/gold/mart_daily_revenue.py \\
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


SILVER_TABLE = "lakehouse.silver.fact_trips"
GOLD_TABLE = "lakehouse.gold.mart_daily_revenue"


def parse_arguments():
    parser = argparse.ArgumentParser(description="Gold Mart — Daily Revenue")
    parser.add_argument("--cob_dt", required=True, help="Business date (YYYY-MM-DD)")
    return parser.parse_args()


def build_daily_revenue(spark, cob_dt: str, logger):
    """
    Build daily revenue aggregation from Silver fact_trips.

    Grain: 1 row per calendar day.
    Idempotency: overwritePartitions ensures re-runs overwrite the same cob_dt.
    """
    logger.info("gold_job_start", mart="daily_revenue", cob_dt=cob_dt)

    # Read Silver fact_trips for the business date
    trips_df = spark.table(SILVER_TABLE).filter(F.col("cob_dt") == cob_dt)

    # Aggregate by trip date (derived from pickup_datetime)
    daily_df = (
        trips_df
        .withColumn("trip_date", F.to_date("pickup_datetime"))
        .groupBy("trip_date")
        .agg(
            F.count("*").alias("total_trips"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("fare_amount").alias("avg_fare"),
            F.avg("tip_amount").alias("avg_tip"),
            F.avg("trip_distance_miles").alias("avg_trip_distance"),
            F.avg("trip_duration_min").alias("avg_trip_duration_min"),
            F.countDistinct("pickup_zone_id").alias("unique_pickup_zones"),
        )
        .withColumn("cob_dt", F.lit(cob_dt).cast("date"))
    )

    record_count = daily_df.count()
    logger.info("gold_aggregation_complete", mart="daily_revenue", records=record_count)

    # Write to Gold
    try:
        spark.sql(f"DESCRIBE TABLE {GOLD_TABLE}")
        daily_df.writeTo(GOLD_TABLE).overwritePartitions()
    except Exception:
        daily_df.writeTo(GOLD_TABLE).createOrReplace()

    logger.info("gold_write_complete", table=GOLD_TABLE, records=record_count)
    return record_count


def main():
    args = parse_arguments()
    logger = get_logger("gold_daily_revenue")
    spark = None

    try:
        spark = get_spark_session("gold-daily-revenue")
        set_flag("gold_daily_revenue", "gold", "R", args.cob_dt)

        record_count = build_daily_revenue(spark, args.cob_dt, logger)

        set_flag("gold_daily_revenue", "gold", "S", args.cob_dt)
        logger.info("gold_job_complete", records=record_count)

    except Exception as e:
        logger.error("gold_job_failed", error=str(e))
        set_flag("gold_daily_revenue", "gold", "F", args.cob_dt)
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()
