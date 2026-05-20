"""
Silver to Gold processing job.

Reads cleaned Parquet from Silver layer and produces analytical
aggregation tables in the Gold layer.

Tables produced:
  1. articles_per_day:    date | source | count
  2. articles_per_source: source | total_articles | avg_word_count | latest_scraped_at
  3. articles_per_category: category | source | count | date
  4. top_keywords:       keyword | count | date
"""

import logging
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from processing.utils.spark_session import create_spark_session

from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

SILVER_BUCKET = os.environ.get("MINIO_BUCKET_SILVER", "silver")
GOLD_BUCKET = os.environ.get("MINIO_BUCKET_GOLD", "gold")

# Common English stopwords (no external NLP library needed)
STOPWORDS = {
    "the", "a", "an", "and", "or", "but", "in", "on", "at", "to", "for",
    "of", "with", "by", "from", "is", "are", "was", "were", "be", "been",
    "being", "have", "has", "had", "do", "does", "did", "will", "would",
    "could", "should", "may", "might", "shall", "can", "need", "dare",
    "it", "its", "he", "she", "they", "we", "you", "i", "me", "him", "her",
    "them", "us", "my", "your", "his", "our", "their", "this", "that",
    "these", "those", "which", "who", "whom", "what", "where", "when",
    "how", "why", "not", "no", "nor", "as", "if", "then", "than", "too",
    "very", "just", "about", "above", "after", "again", "all", "also",
    "am", "any", "because", "before", "between", "both", "each", "few",
    "more", "most", "other", "over", "own", "same", "so", "some", "such",
    "up", "out", "only", "into", "down", "off", "over", "under", "only",
    "said", "say", "says", "new", "one", "two", "also", "like", "just",
    "get", "got", "make", "made", "go", "going", "gone", "went", "come",
    "came", "take", "took", "see", "saw", "know", "knew", "think", "thought",
    "back", "still", "well", "even", "much", "now", "here", "there",
}


def silver_to_gold(date_partition=None):
    """Process Silver Parquet -> Gold aggregation tables."""
    spark = create_spark_session("SilverToGold")

    if date_partition is None:
        date_partition = datetime.now(timezone.utc).strftime("%Y/%m/%d")

    logger.info(f"Processing Silver data for date partition: {date_partition}")

    # Read Silver data for both sources
    silver_dfs = []
    for source in ["bbc", "cnn"]:
        silver_path = f"s3a://{SILVER_BUCKET}/{source}/{date_partition}"
        try:
            df = spark.read.parquet(silver_path)
            silver_dfs.append(df)
            logger.info(f"Read {df.count()} rows from {silver_path}")
        except Exception as e:
            logger.warning(f"No Silver data for {source}: {e}")
            continue

    if not silver_dfs:
        logger.warning("No Silver data found. Exiting.")
        spark.stop()
        return

    from pyspark.sql import DataFrame
    df = silver_dfs[0]
    for other_df in silver_dfs[1:]:
        df = df.unionByName(other_df)

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # ─── Table 1: articles_per_day ───
    articles_per_day = df.groupBy(
        F.col("processing_date").alias("date"),
        F.col("source")
    ).agg(
        F.count("*").alias("count")
    )
    gold_path = f"s3a://{GOLD_BUCKET}/articles_per_day/date={today}"
    articles_per_day.write.mode("overwrite").parquet(gold_path)
    logger.info(f"Wrote articles_per_day to {gold_path}")

    # ─── Table 2: articles_per_source ───
    articles_per_source = df.groupBy("source").agg(
        F.count("*").alias("total_articles"),
        F.avg("word_count").alias("avg_word_count"),
        F.max("scraped_at").alias("latest_scraped_at"),
    )
    gold_path = f"s3a://{GOLD_BUCKET}/articles_per_source"
    articles_per_source.write.mode("overwrite").parquet(gold_path)
    logger.info(f"Wrote articles_per_source to {gold_path}")

    # ─── Table 3: articles_per_category ───
    articles_per_category = df.groupBy(
        F.col("category"),
        F.col("source"),
        F.col("processing_date").alias("date"),
    ).agg(
        F.count("*").alias("count"),
    )
    gold_path = f"s3a://{GOLD_BUCKET}/articles_per_category"
    articles_per_category.write.mode("overwrite").parquet(gold_path)
    logger.info(f"Wrote articles_per_category to {gold_path}")

    # ─── Table 4: top_keywords ───
    stopwords_broadcast = spark.sparkContext.broadcast(STOPWORDS)

    def extract_keywords(content):
        if not content:
            return []
        words = content.lower().split()
        return [w.strip(".,;:!?\"'()-") for w in words
                if len(w) > 3 and w.strip(".,;:!?\"'()-") not in stopwords_broadcast.value]

    from pyspark.sql.types import ArrayType, StringType
    keywords_udf = F.udf(extract_keywords, ArrayType(StringType()))

    keywords_df = df \
        .withColumn("keywords", keywords_udf(F.col("content"))) \
        .withColumn("keyword", F.explode(F.col("keywords"))) \
        .filter(F.col("keyword").isNotNull()) \
        .groupBy(
            F.col("keyword"),
            F.col("processing_date").alias("date"),
        ).agg(
            F.count("*").alias("count")
        ).orderBy(F.col("count").desc())

    # Keep top 100 keywords per day
    from pyspark.sql.window import Window
    window = Window.partitionBy("date").orderBy(F.col("count").desc())
    top_keywords = keywords_df \
        .withColumn("rank", F.row_number().over(window)) \
        .filter(F.col("rank") <= 100) \
        .drop("rank")

    gold_path = f"s3a://{GOLD_BUCKET}/top_keywords/date={today}"
    top_keywords.write.mode("overwrite").parquet(gold_path)
    logger.info(f"Wrote top_keywords to {gold_path}")

    spark.stop()
    logger.info("Silver to Gold processing complete")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    silver_to_gold()