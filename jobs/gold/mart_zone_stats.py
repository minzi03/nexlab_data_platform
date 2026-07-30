"""
Gold Mart — Zone-Level Monthly Statistics

Joins Silver fact_trips with dim_zones to produce zone-level aggregations
by month. Answers: "Which zones generate the most revenue?"

Usage:
    spark-submit --master spark://spark-master:7077 \\
        jobs/gold/mart_zone_stats.py \\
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


SILVER_TRIPS = "lakehouse.silver.fact_trips"
SILVER_ZONES = "lakehouse.silver.dim_zones"
GOLD_TABLE = "lakehouse.gold.mart_zone_stats"


def parse_arguments():
    parser = argparse.ArgumentParser(description="Gold Mart — Zone Stats")
    parser.add_argument("--cob_dt", required=True, help="Business date (YYYY-MM-DD)")
    return parser.parse_args()


def build_zone_stats(spark, cob_dt: str, logger):
    """
    Build zone-level monthly statistics by joining trips with zones.

    Grain: 1 row per (zone, month).
    Joins: fact_trips → dim_zones (pickup zone).
    """
    logger.info("gold_job_start", mart="zone_stats", cob_dt=cob_dt)

    trips_df = spark.table(SILVER_TRIPS).filter(F.col("cob_dt") == cob_dt)
    zones_df = spark.table(SILVER_ZONES).filter(F.col("is_current") == True)

    # Join trips with zones (pickup zone)
    joined_df = trips_df.join(
        zones_df,
        trips_df.pickup_zone_id == zones_df.zone_id,
        "left",
    )

    # Aggregate by zone and month
    zone_stats_df = (
        joined_df
        .withColumn("stat_month", F.date_format("pickup_datetime", "yyyy-MM"))
        .groupBy("zone_id", "zone_name", "borough", "stat_month")
        .agg(
            F.count("*").alias("total_pickups"),
            F.sum("fare_amount").alias("total_fare"),
            F.avg("fare_amount").alias("avg_fare"),
            F.countDistinct("dropoff_zone_id").alias("unique_dropoff_zones"),
        )
        .withColumnRenamed("total_fare", "total_revenue")
        .withColumn("cob_dt", F.lit(cob_dt).cast("date"))
    )

    record_count = zone_stats_df.count()
    logger.info("gold_aggregation_complete", mart="zone_stats", records=record_count)

    try:
        spark.sql(f"DESCRIBE TABLE {GOLD_TABLE}")
        zone_stats_df.writeTo(GOLD_TABLE).overwritePartitions()
    except Exception:
        zone_stats_df.writeTo(GOLD_TABLE).createOrReplace()

    logger.info("gold_write_complete", table=GOLD_TABLE, records=record_count)
    return record_count


def main():
    args = parse_arguments()
    logger = get_logger("gold_zone_stats")
    spark = None

    try:
        spark = get_spark_session("gold-zone-stats")
        set_flag("gold_zone_stats", "gold", "R", args.cob_dt)

        record_count = build_zone_stats(spark, args.cob_dt, logger)

        set_flag("gold_zone_stats", "gold", "S", args.cob_dt)
        logger.info("gold_job_complete", records=record_count)

    except Exception as e:
        logger.error("gold_job_failed", error=str(e))
        set_flag("gold_zone_stats", "gold", "F", args.cob_dt)
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()
