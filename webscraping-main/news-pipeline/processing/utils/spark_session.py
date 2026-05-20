"""Shared SparkSession factory for the news pipeline."""

import os
from pyspark.sql import SparkSession

SPARK_HOME = os.environ.get("SPARK_HOME", "/opt/spark")


def create_spark_session(app_name="NewsPipeline"):
    """Create and return a SparkSession configured for local mode with MinIO/S3 and PostgreSQL JDBC."""
    # Detect PostgreSQL JDBC driver JAR
    jdbc_jars = []
    jars_dir = os.path.join(SPARK_HOME, "jars")
    if os.path.isdir(jars_dir):
        for f in os.listdir(jars_dir):
            if f.startswith("postgresql-") and f.endswith(".jar"):
                jdbc_jars.append(os.path.join(jars_dir, f))

    builder = SparkSession.builder \
        .appName(app_name) \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.driver.memory", "1g") \
        .config("spark.driver.maxResultSize", "512m") \
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")) \
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ACCESS_KEY", "minioadmin")) \
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_SECRET_KEY", "minioadmin")) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .config("spark.sql.adaptive.enabled", "true")

    if jdbc_jars:
        builder = builder.config("spark.jars", ",".join(jdbc_jars))

    return builder.getOrCreate()