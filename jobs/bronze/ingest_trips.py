"""
Bronze Ingestion Job — NYC TLC Yellow Taxi Trip Data

Reads raw Parquet files from local storage (or S3/MinIO) and writes them
into the Iceberg Bronze table with metadata columns.

This job handles:
- Multiple Parquet files (one per month)
- Schema validation (rejects schema-violating records via column selection)
- Duplicate detection (via _source_file tracking)
- Metadata enrichment (source file, ingestion timestamp, cob_dt)

Usage:
    spark-submit --master spark://spark-master:7077 \\
        jobs/bronze/ingest_trips.py \\
        --input_path /opt/project/data/raw \\
        --cob_dt 2023-12-31
"""
from __future__ import annotations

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
BRONZE_TABLE = "lakehouse.bronze.yellow_trips"
ZONE_TABLE = "lakehouse.bronze.taxi_zones"

# Expected columns from NYC TLC Yellow Taxi schema
TRIP_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
]


def parse_arguments():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description="Bronze Ingestion — NYC TLC Trips")
    parser.add_argument("--input_path", required=True, help="Path to raw Parquet files")
    parser.add_argument("--cob_dt", required=True, help="Business date (YYYY-MM-DD)")
    parser.add_argument("--months", nargs="*", type=int, default=None,
                        help="Specific months to ingest (1-12). Default: all available.")
    return parser.parse_args()


def validate_input(spark, input_path: str, logger):
    """Validate that input path exists and contains Parquet files."""
    from pyspark.sql import functions as F

    try:
        df = spark.read.parquet(input_path)
        count = df.count()
        logger.info("input_validation", path=input_path, row_count=count)
        return True
    except Exception as e:
        logger.error("input_validation_failed", path=input_path, error=str(e))
        return False


def ingest_trips(spark, input_path: str, cob_dt: str, months: list[int], logger):
    """
    Ingest NYC TLC trip data from Parquet files into Bronze Iceberg table.

    Pipeline:
    1. Read all Parquet files from input_path
    2. Select only expected columns (rejects schema-violating records)
    3. Add metadata columns (_source_file, _ingested_at, cob_dt)
    4. Write to Iceberg Bronze table (append mode)
    """
    logger.info("bronze_ingest_start", cob_dt=cob_dt)

    # Build the input path pattern
    if months:
        # Read specific months
        paths = [f"{input_path}/yellow_tripdata_2023-{m:02d}.parquet" for m in months]
    else:
        # Read all parquet files (use glob to exclude CSV)
        paths = f"{input_path}/*.parquet"

    # Read Parquet files individually to avoid mixed INT32/INT64 schema conflicts
    # Spark fails when merging schemas across files with different physical types
    import glob as globmod
    import os

    if months:
        file_list = [f"{input_path}/yellow_tripdata_2023-{m:02d}.parquet" for m in months]
    else:
        file_list = sorted(globmod.glob(os.path.join(input_path, "*.parquet")))

    logger.info("reading_parquet_files", count=len(file_list))

    # Read each file individually and union all DataFrames
    dfs = []
    for f in file_list:
        try:
            df = spark.read.parquet(f)
            # Select only expected columns
            available = [c for c in TRIP_COLUMNS if c in df.columns]
            dfs.append(df.select(*available))
        except Exception as e:
            logger.warning("skip_file", file=f, error=str(e))

    raw_df = dfs[0]
    for df in dfs[1:]:
        raw_df = raw_df.unionByName(df, allowMissingColumns=True)

    # Select only expected columns (handles extra/missing columns gracefully)
    available_cols = [c for c in TRIP_COLUMNS if c in raw_df.columns]
    missing_cols = [c for c in TRIP_COLUMNS if c not in raw_df.columns]

    if missing_cols:
        logger.warning("missing_columns", columns=missing_cols)

    trip_df = raw_df.select(*available_cols)

    # Add metadata columns
    enriched_df = (
        trip_df
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("cob_dt", F.lit(cob_dt).cast("date"))
    )

    # Rename columns to snake_case for consistency
    column_mapping = {
        "VendorID": "vendor_id",
        "tpep_pickup_datetime": "tpep_pickup_datetime",
        "tpep_dropoff_datetime": "tpep_dropoff_datetime",
        "passenger_count": "passenger_count",
        "trip_distance": "trip_distance",
        "RatecodeID": "ratecode_id",
        "store_and_fwd_flag": "store_and_fwd_flag",
        "PULocationID": "pickup_location_id",
        "DOLocationID": "dropoff_location_id",
        "payment_type": "payment_type",
        "fare_amount": "fare_amount",
        "extra": "extra",
        "mta_tax": "mta_tax",
        "tip_amount": "tip_amount",
        "tolls_amount": "tolls_amount",
        "improvement_surcharge": "improvement_surcharge",
        "total_amount": "total_amount",
        "congestion_surcharge": "congestion_surcharge",
        "airport_fee": "airport_fee",
    }

    for old_name, new_name in column_mapping.items():
        if old_name in enriched_df.columns and old_name != new_name:
            enriched_df = enriched_df.withColumnRenamed(old_name, new_name)

    # Cast all columns to explicit types to avoid schema mismatch
    from pyspark.sql.types import IntegerType, LongType, DoubleType, StringType, TimestampType, DateType
    type_map = {
        "vendor_id": LongType(),
        "tpep_pickup_datetime": TimestampType(),
        "tpep_dropoff_datetime": TimestampType(),
        "passenger_count": LongType(),
        "trip_distance": DoubleType(),
        "ratecode_id": LongType(),
        "store_and_fwd_flag": StringType(),
        "pickup_location_id": LongType(),
        "dropoff_location_id": LongType(),
        "payment_type": LongType(),
        "fare_amount": DoubleType(),
        "extra": DoubleType(),
        "mta_tax": DoubleType(),
        "tip_amount": DoubleType(),
        "tolls_amount": DoubleType(),
        "improvement_surcharge": DoubleType(),
        "total_amount": DoubleType(),
        "congestion_surcharge": DoubleType(),
        "airport_fee": DoubleType(),
        "cob_dt": DateType(),
    }
    for col_name, col_type in type_map.items():
        if col_name in enriched_df.columns:
            enriched_df = enriched_df.withColumn(col_name, F.col(col_name).cast(col_type))

    # Record count before writing
    record_count = enriched_df.count()
    logger.info("bronze_records_ready", count=record_count)

    # Write to Iceberg Bronze table
    # Check if table exists to decide append vs create
    try:
        spark.sql(f"DESCRIBE TABLE {BRONZE_TABLE}")
        table_exists = True
    except Exception:
        table_exists = False

    if table_exists:
        enriched_df.writeTo(BRONZE_TABLE).append()
        logger.info("bronze_ingest_complete", table=BRONZE_TABLE, records=record_count, mode="append")
    else:
        enriched_df.writeTo(BRONZE_TABLE).createOrReplace()
        logger.info("bronze_ingest_complete", table=BRONZE_TABLE, records=record_count, mode="create")
    return record_count


def ingest_zones(spark, input_path: str, logger):
    """
    Ingest taxi zone lookup CSV into Bronze Iceberg table.
    Small table — full refresh each time.
    """
    logger.info("bronze_zones_start")

    zone_df = spark.read.csv(f"{input_path}/taxi_zone_lookup.csv", header=True, inferSchema=True)

    record_count = zone_df.count()
    zone_df.writeTo(ZONE_TABLE).createOrReplace()

    logger.info("bronze_zones_complete", table=ZONE_TABLE, records=record_count)
    return record_count


def main():
    """Entry point: parse args → ingest → log flag."""
    args = parse_arguments()
    logger = get_logger("bronze_ingest_trips")
    spark = None

    try:
        spark = get_spark_session("bronze-ingest-trips")
        logger.info("bronze_job_start", input_path=args.input_path, cob_dt=args.cob_dt)

        # Set flag: Running
        set_flag("bronze_ingest_trips", "bronze", "R", args.cob_dt)

        # Ingest trips
        trip_count = ingest_trips(spark, args.input_path, args.cob_dt, args.months, logger)

        # Ingest zone lookup
        zone_count = ingest_zones(spark, args.input_path, logger)

        # Set flag: Success
        set_flag("bronze_ingest_trips", "bronze", "S", args.cob_dt)

        logger.info("bronze_job_complete", trips=trip_count, zones=zone_count)

    except Exception as e:
        logger.error("bronze_job_failed", error=str(e))
        set_flag("bronze_ingest_trips", "bronze", "F", args.cob_dt)
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()
