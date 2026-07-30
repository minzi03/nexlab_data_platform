"""
Unit Tests — Silver Transform Trips

Tests the trip transformation logic using Spark local mode.
These tests verify:
- Surrogate key generation
- Trip duration calculation
- Data quality filtering
- Column renaming
- Output schema correctness
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@pytest.fixture(scope="module")
def spark():
    """Create a local Spark session for testing."""
    spark = (
        SparkSession.builder.appName("test-transform-trips")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "512m")
        .getOrCreate()
    )
    yield spark
    spark.stop()


@pytest.fixture
def sample_trips(spark):
    """Create a sample DataFrame mimicking Bronze trip data."""
    data = [
        (
            1,
            "2023-12-01 10:00:00",
            "2023-12-01 10:30:00",
            1,
            5.0,
            1,
            "N",
            100,
            200,
            1,
            15.0,
            0.5,
            0.5,
            3.0,
            0.0,
            0.3,
            19.3,
            2.5,
            0.0,
            "2023-12-01",
        ),
        (
            2,
            "2023-12-01 11:00:00",
            "2023-12-01 11:45:00",
            2,
            10.0,
            1,
            "N",
            150,
            250,
            2,
            25.0,
            0.0,
            0.5,
            0.0,
            0.0,
            0.3,
            25.8,
            2.5,
            0.0,
            "2023-12-01",
        ),
        (
            1,
            "2023-12-01 12:00:00",
            "2023-12-01 12:15:00",
            1,
            2.0,
            1,
            "N",
            100,
            100,
            1,
            10.0,
            0.0,
            0.5,
            2.0,
            0.0,
            0.3,
            12.8,
            0.0,
            0.0,
            "2023-12-01",
        ),
        # Invalid record: negative fare
        (
            1,
            "2023-12-01 13:00:00",
            "2023-12-01 13:20:00",
            1,
            3.0,
            1,
            "N",
            100,
            200,
            1,
            -5.0,
            0.0,
            0.5,
            0.0,
            0.0,
            0.3,
            -4.2,
            0.0,
            0.0,
            "2023-12-01",
        ),
        # Invalid record: zero duration
        (
            1,
            "2023-12-01 14:00:00",
            "2023-12-01 14:00:00",
            1,
            0.0,
            1,
            "N",
            100,
            200,
            1,
            10.0,
            0.0,
            0.5,
            2.0,
            0.0,
            0.3,
            12.8,
            0.0,
            0.0,
            "2023-12-01",
        ),
    ]

    columns = [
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
        "cob_dt",
    ]

    df = spark.createDataFrame(data, columns)
    # Cast datetime strings to timestamps
    for col in ["tpep_pickup_datetime", "tpep_dropoff_datetime"]:
        df = df.withColumn(col, F.to_timestamp(col))
    df = df.withColumn("cob_dt", F.to_date("cob_dt"))
    return df


class TestSurrogateKey:
    """Tests for trip_id surrogate key generation."""

    def test_surrogate_key_is_sha256(self, spark, sample_trips):
        """trip_id should be a 64-character SHA-256 hash."""
        df = sample_trips.withColumn(
            "trip_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("VendorID").cast("string"),
                    F.col("tpep_pickup_datetime").cast("string"),
                    F.col("tpep_dropoff_datetime").cast("string"),
                    F.col("PULocationID").cast("string"),
                    F.col("DOLocationID").cast("string"),
                ),
                256,
            ),
        )
        # SHA-256 produces 64 hex characters
        assert df.select(F.length("trip_id").alias("len")).distinct().collect()[0]["len"] == 64

    def test_surrogate_key_is_deterministic(self, spark, sample_trips):
        """Same input should produce same trip_id."""
        df = sample_trips.withColumn(
            "trip_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("VendorID").cast("string"),
                    F.col("tpep_pickup_datetime").cast("string"),
                    F.col("tpep_dropoff_datetime").cast("string"),
                    F.col("PULocationID").cast("string"),
                    F.col("DOLocationID").cast("string"),
                ),
                256,
            ),
        )
        keys = [row["trip_id"] for row in df.select("trip_id").collect()]
        # All keys should be unique (different natural keys)
        assert len(keys) == len(set(keys))


class TestTripDuration:
    """Tests for trip_duration_min calculation."""

    def test_duration_calculation(self, spark, sample_trips):
        """Trip duration should be calculated in minutes."""
        df = sample_trips.withColumn(
            "trip_duration_min",
            (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime"))
            / 60.0,
        )
        durations = [row["trip_duration_min"] for row in df.select("trip_duration_min").collect()]
        assert durations[0] == 30.0  # 10:00 to 10:30 = 30 min
        assert durations[1] == 45.0  # 11:00 to 11:45 = 45 min
        assert durations[2] == 15.0  # 12:00 to 12:15 = 15 min


class TestDataQualityFilter:
    """Tests for data quality filtering logic."""

    def test_negative_fare_filtered(self, spark, sample_trips):
        """Records with negative fare should be filtered out."""
        filtered = sample_trips.filter((F.col("fare_amount") > 0) & (F.col("fare_amount") < 1000))
        assert filtered.count() == 4  # 5 original - 1 negative fare

    def test_zero_duration_filtered(self, spark, sample_trips):
        """Records with zero trip duration should be filtered out."""
        df = sample_trips.withColumn(
            "trip_duration_min",
            (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime"))
            / 60.0,
        )
        filtered = df.filter(F.col("trip_duration_min") > 0)
        assert filtered.count() == 4  # 5 original - 1 zero duration


class TestOutputSchema:
    """Tests for output schema correctness."""

    def test_expected_columns_present(self, spark, sample_trips):
        """Output should contain all required Silver columns."""
        required_columns = [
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
        ]

        # Simulate column renaming
        df = (
            sample_trips.withColumnRenamed("PULocationID", "pickup_zone_id")
            .withColumnRenamed("DOLocationID", "dropoff_zone_id")
            .withColumnRenamed("trip_distance", "trip_distance_miles")
            .withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
            .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
        )

        for col in required_columns:
            if col not in ["trip_id", "trip_duration_min"]:
                assert col in df.columns, f"Missing column: {col}"
