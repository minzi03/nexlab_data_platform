"""
Gold Mart — Hourly Demand Patterns

Aggregates trips by hour of day to reveal demand patterns:
peak hours, average passengers, busiest pickup zone per hour.

Usage:
    spark-submit --master spark://spark-master:7077 \\
        jobs/gold/mart_hourly_patterns.py \\
        --cob_dt 2023-12-31
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from shared.spark_session import get_spark_session
from shared.logger import get_logger
from shared.ops import set_flag


SILVER_TABLE = "lakehouse.silver.fact_trips"
GOLD_TABLE = "lakehouse.gold.mart_hourly_patterns"


def parse_arguments():
    parser = argparse.ArgumentParser(description="Gold Mart — Hourly Patterns")
    parser.add_argument("--cob_dt", required=True, help="Business date (YYYY-MM-DD)")
    return parser.parse_args()


def build_hourly_patterns(spark, cob_dt: str, logger):
    """
    Build hourly demand patterns from Silver fact_trips.

    Grain: 1 row per (date, hour).
    Includes: trip count, avg fare, avg passengers, peak pickup zone.
    """
    logger.info("gold_job_start", mart="hourly_patterns", cob_dt=cob_dt)

    trips_df = spark.table(SILVER_TABLE).filter(F.col("cob_dt") == cob_dt)

    # Add hour-of-day column
    hourly_df = trips_df.withColumn("hour_of_day", F.hour("pickup_datetime"))

    # Aggregate by date and hour
    agg_df = (
        hourly_df
        .withColumn("trip_date", F.to_date("pickup_datetime"))
        .groupBy("trip_date", "hour_of_day")
        .agg(
            F.count("*").alias("total_trips"),
            F.avg("fare_amount").alias("avg_fare"),
            F.avg("passenger_count").alias("avg_passengers"),
        )
    )

    # Find peak pickup zone per hour (mode)
    peak_zone_df = (
        hourly_df
        .groupBy("hour_of_day", "pickup_zone_id")
        .agg(F.count("*").alias("zone_count"))
        .withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("hour_of_day").orderBy(F.desc("zone_count"))
            ),
        )
        .filter(F.col("rn") == 1)
        .select("hour_of_day", F.col("pickup_zone_id").alias("peak_zone_pickup"))
    )

    # Join with peak zone
    result_df = (
        agg_df
        .join(peak_zone_df, "hour_of_day", "left")
        .withColumn("cob_dt", F.lit(cob_dt).cast("date"))
    )

    record_count = result_df.count()
    logger.info("gold_aggregation_complete", mart="hourly_patterns", records=record_count)

    try:
        spark.sql(f"DESCRIBE TABLE {GOLD_TABLE}")
        result_df.writeTo(GOLD_TABLE).overwritePartitions()
    except Exception:
        result_df.writeTo(GOLD_TABLE).createOrReplace()

    logger.info("gold_write_complete", table=GOLD_TABLE, records=record_count)
    return record_count


def main():
    args = parse_arguments()
    logger = get_logger("gold_hourly_patterns")
    spark = None

    try:
        spark = get_spark_session("gold-hourly-patterns")
        set_flag("gold_hourly_patterns", "gold", "R", args.cob_dt)

        record_count = build_hourly_patterns(spark, args.cob_dt, logger)

        set_flag("gold_hourly_patterns", "gold", "S", args.cob_dt)
        logger.info("gold_job_complete", records=record_count)

    except Exception as e:
        logger.error("gold_job_failed", error=str(e))
        set_flag("gold_hourly_patterns", "gold", "F", args.cob_dt)
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()
