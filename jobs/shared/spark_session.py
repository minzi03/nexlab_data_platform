"""
Spark Session factory with Iceberg support.

Creates a SparkSession configured to connect to:
- Iceberg REST catalog (via MinIO S3 storage)
- Local Spark master
"""

from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "nexlab-data-platform") -> SparkSession:
    """
    Create and return a SparkSession with Iceberg configuration.

    The session connects to the Iceberg REST catalog running at
    iceberg-rest:8181 and uses MinIO as the underlying S3-compatible
    object storage.
    """
    spark = (
        SparkSession.builder.appName(app_name)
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

    # Suppress excessive Spark logging
    spark.sparkContext.setLogLevel("WARN")

    return spark
