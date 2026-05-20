"""
Write Gold analytics tables from MinIO to PostgreSQL for Power BI.

Reads each Gold Parquet table from MinIO and writes it to the
news_analytics PostgreSQL database using Spark JDBC.
"""

import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from processing.utils.spark_session import create_spark_session

from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

GOLD_BUCKET = os.environ.get("MINIO_BUCKET_GOLD", "gold")

PG_HOST = os.environ.get("POSTGRES_ANALYTICS_HOST", "postgres")
PG_PORT = os.environ.get("POSTGRES_ANALYTICS_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_ANALYTICS_DB", "news_analytics")
PG_USER = os.environ.get("POSTGRES_ANALYTICS_USER", "airflow")
PG_PASSWORD = os.environ.get("POSTGRES_ANALYTICS_PASSWORD", "airflow")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPERTIES = {
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver",
}

GOLD_TABLES = {
    "articles_per_day": f"s3a://{GOLD_BUCKET}/articles_per_day",
    "articles_per_source": f"s3a://{GOLD_BUCKET}/articles_per_source",
    "articles_per_category": f"s3a://{GOLD_BUCKET}/articles_per_category",
    "top_keywords": f"s3a://{GOLD_BUCKET}/top_keywords",
}


def gold_to_postgres():
    """Read Gold Parquet from MinIO and write each table to PostgreSQL."""
    spark = create_spark_session("GoldToPostgres")

    results = {}

    for table_name, s3_path in GOLD_TABLES.items():
        try:
            logger.info(f"Reading {table_name} from {s3_path}")
            df = spark.read.parquet(s3_path)
            row_count = df.count()
            logger.info(f"  Read {row_count} rows from {table_name}")

            if row_count == 0:
                logger.warning(f"  Skipping {table_name}: no data")
                results[table_name] = {"rows": 0, "status": "skipped"}
                continue

            # Normalize column types for PostgreSQL compatibility
            for field in df.schema.fields:
                dtype = str(field.dataType)
                col_name = field.name
                if dtype == "TimestampType":
                    df = df.withColumn(col_name, F.col(col_name).cast("timestamp"))
                elif dtype == "StringType" and col_name.endswith("_at"):
                    df = df.withColumn(
                        col_name,
                        F.coalesce(
                            F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSZ"),
                            F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss.SSSZ"),
                            F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ssXXX"),
                            F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss"),
                        ),
                    )

            logger.info(f"  Writing {row_count} rows to PostgreSQL table {table_name}")
            df.write \
                .format("jdbc") \
                .option("url", JDBC_URL) \
                .option("dbtable", table_name) \
                .option("user", PG_USER) \
                .option("password", PG_PASSWORD) \
                .option("truncate", "true") \
                .option("stringtype", "unspecified") \
                .mode("overwrite") \
                .save()

            logger.info(f"  Successfully wrote {row_count} rows to {table_name}")
            results[table_name] = {"rows": row_count, "status": "written"}

        except Exception as e:
            logger.error(f"  Failed to write {table_name}: {e}")
            results[table_name] = {"rows": 0, "status": f"error: {e}"}

    spark.stop()
    logger.info(f"Gold to PostgreSQL complete: {results}")
    return results


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    gold_to_postgres()