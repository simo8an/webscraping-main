"""
Bronze to Silver processing job.

Reads raw JSON from Bronze layer, applies cleaning transformations,
and writes Parquet to Silver layer.

Transformations:
- Strip HTML tags from content (using PySpark regexp_replace)
- Normalize whitespace (using PySpark regexp_replace)
- Convert published_at to proper TimestampType
- Lowercase and trim all string fields
- Deduplicate by URL (keep first by scraped_at)
- Filter out articles with content < 200 chars
- Add word_count column
- Add processing_date column
"""

import logging
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from processing.utils.spark_session import create_spark_session

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

logger = logging.getLogger(__name__)

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
BRONZE_BUCKET = os.environ.get("MINIO_BUCKET_BRONZE", "bronze")
SILVER_BUCKET = os.environ.get("MINIO_BUCKET_SILVER", "silver")


def bronze_to_silver(date_partition=None):
    """Process Bronze JSON -> Silver Parquet.

    Args:
        date_partition: Optional date string (YYYY/MM/DD). Defaults to today.
    """
    spark = create_spark_session("BronzeToSilver")

    if date_partition is None:
        date_partition = datetime.now(timezone.utc).strftime("%Y/%m/%d")

    logger.info(f"Processing Bronze data for date partition: {date_partition}")

    # Read all Bronze JSON for both sources
    # S3A doesn't support ** glob, so we read per-source per-date partition
    bronze_path = f"s3a://{BRONZE_BUCKET}"
    logger.info(f"Reading from: {bronze_path}")

    dfs = []
    for source in ["bbc", "cnn"]:
        try:
            source_df = spark.read.json(f"{bronze_path}/{source}/*/*/*/*.json", multiLine=True)
            count = source_df.count()
            logger.info(f"Read {count} rows from {bronze_path}/{source}")
            dfs.append(source_df)
        except Exception as e:
            logger.warning(f"No Bronze data for {source}: {e}")
            continue

    if not dfs:
        logger.warning("No data found in Bronze layer. Exiting.")
        spark.stop()
        return

    df = dfs[0]
    for other_df in dfs[1:]:
        df = df.unionByName(other_df, allowMissingColumns=True)

    input_count = df.count()
    logger.info(f"Read {input_count} rows from Bronze layer")

    if input_count == 0:
        logger.warning("No data found in Bronze layer. Exiting.")
        spark.stop()
        return

    # Apply transformations using PySpark built-in functions (no Python UDFs)
    # Strip HTML tags: remove anything between < and >
    # Normalize whitespace: collapse multiple spaces/newlines into single space
    df_clean = df \
        .withColumn("content", F.regexp_replace(F.col("content"), r"<[^>]+>", "")) \
        .withColumn("content", F.regexp_replace(F.col("content"), r"\s+", " ")) \
        .withColumn("content", F.trim(F.col("content"))) \
        .withColumn("title", F.trim(F.lower(F.col("title")))) \
        .withColumn("summary", F.trim(F.lower(F.col("summary")))) \
        .withColumn("source", F.trim(F.upper(F.col("source")))) \
        .withColumn("category", F.trim(F.lower(F.col("category")))) \
        .withColumn("url", F.trim(F.col("url")))

    # Convert published_at to timestamp
    # Handle multiple date formats: with/without milliseconds, with Z or timezone offset
    df_clean = df_clean.withColumn(
        "published_at",
        F.coalesce(
            F.to_timestamp(F.col("published_at"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSZ"),
            F.to_timestamp(F.col("published_at"), "yyyy-MM-dd'T'HH:mm:ss.SSSZ"),
            F.to_timestamp(F.col("published_at"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
            F.to_timestamp(F.col("published_at"), "yyyy-MM-dd'T'HH:mm:ss"),
            F.to_timestamp(F.col("published_at"), "yyyy-MM-dd"),
        )
    )

    # Deduplicate by URL, keep first occurrence by scraped_at
    from pyspark.sql.window import Window
    window = Window.partitionBy("url").orderBy(F.col("scraped_at").desc())
    df_clean = df_clean.withColumn("row_num", F.row_number().over(window)) \
        .filter(F.col("row_num") == 1) \
        .drop("row_num")

    # Filter out short content
    df_clean = df_clean.filter(F.length(F.col("content")) >= 200)

    # Add derived columns
    df_clean = df_clean \
        .withColumn("word_count", F.size(F.split(F.col("content"), " "))) \
        .withColumn("processing_date", F.current_date())

    output_count = df_clean.count()
    dropped_count = input_count - output_count
    logger.info(f"Transformation complete: {input_count} input -> {output_count} output ({dropped_count} dropped)")

    # Push row counts to XCom so lineage can record them
    # (Airflow BashOperator picks up JSON on the last line of stdout)
    print(f'{{"row_counts": {{"input": {input_count}, "output": {output_count}, "dropped": {dropped_count}}}}}')

    # Write to Silver as Parquet, partitioned by source and date
    for source in ["bbc", "cnn"]:
        source_df = df_clean.filter(F.lower(F.col("source")) == source)
        count = source_df.count()
        if count > 0:
            silver_path = f"s3a://{SILVER_BUCKET}/{source}/{date_partition}"
            logger.info(f"Writing {count} rows to {silver_path}")
            source_df.write.mode("overwrite").parquet(silver_path)

    spark.stop()
    logger.info("Bronze to Silver processing complete")
    return input_count, output_count, dropped_count


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    bronze_to_silver()