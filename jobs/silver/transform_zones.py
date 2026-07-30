"""
Silver Transformation Job — Dimension Zones (SCD Type 1)

Reads taxi zone lookup from Bronze and creates/refreshes the Silver dim_zones
table. Since this is a small, static lookup table (265 rows), we use
createOrReplace (full refresh / SCD Type 1).

Usage:
    spark-submit --master spark://spark-master:7077 \\
        jobs/silver/transform_zones.py \\
        --cob_dt 2023-12-31
"""

import argparse
import sys
from pathlib import Path
from datetime import datetime

sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import functions as F
from shared.spark_session import get_spark_session
from shared.logger import get_logger
from shared.ops import set_flag


# ─── Constants ───────────────────────────────────────────────────────────────
BRONZE_TABLE = "lakehouse.bronze.taxi_zones"
SILVER_TABLE = "lakehouse.silver.dim_zones"


def parse_arguments():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description="Silver Transform — Dim Zones")
    parser.add_argument("--cob_dt", required=True, help="Business date (YYYY-MM-DD)")
    return parser.parse_args()


def transform_zones(spark, cob_dt: str, logger):
    """
    Transform Bronze zone lookup into Silver dimension table.

    SCD Type 1: Full refresh. Since zones are static (265 rows, no changes),
    we simply createOrReplace the entire table each run.
    """
    logger.info("silver_transform_start", table="dim_zones", cob_dt=cob_dt)

    # Read from Bronze
    bronze_df = spark.table(BRONZE_TABLE)
    initial_count = bronze_df.count()
    logger.info("bronze_read", count=initial_count)

    # Transform: select and rename columns, add SCD metadata
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    zones_df = (
        bronze_df
        .select(
            F.col("LocationID").cast("int").alias("zone_id"),
            F.col("Zone").alias("zone_name"),
            F.col("Borough").alias("borough"),
        )
        .withColumn("effective_from", F.lit(now).cast("timestamp"))
        .withColumn("effective_to", F.lit("9999-12-31").cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )

    final_count = zones_df.count()

    # Write to Silver — full refresh (createOrReplace)
    zones_df.writeTo(SILVER_TABLE).createOrReplace()

    logger.info(
        "silver_transform_complete",
        table=SILVER_TABLE,
        records=final_count,
    )

    return final_count


def main():
    """Entry point: parse args → transform → log flag."""
    args = parse_arguments()
    logger = get_logger("silver_transform_zones")
    spark = None

    try:
        spark = get_spark_session("silver-transform-zones")
        set_flag("silver_transform_zones", "silver", "R", args.cob_dt)

        record_count = transform_zones(spark, args.cob_dt, logger)

        set_flag("silver_transform_zones", "silver", "S", args.cob_dt)
        logger.info("silver_job_complete", records=record_count)

    except Exception as e:
        logger.error("silver_job_failed", error=str(e))
        set_flag("silver_transform_zones", "silver", "F", args.cob_dt)
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()
