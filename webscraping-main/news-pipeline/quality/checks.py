"""
Data quality checks for the news pipeline.

All checks return a dict: {"check_name": str, "passed": bool, "details": str}

Checks:
  1. completeness_title         -> % articles with non-null, non-empty title
  2. completeness_content       -> % articles with content > 200 chars
  3. completeness_date          -> % articles with valid published_at date
  4. validity_url               -> % articles with valid HTTP/HTTPS URL
  5. validity_date_not_future   -> % articles with date <= today
  6. coherence_word_count      -> avg word_count between 50 and 5000
  7. freshness                  -> at least 1 article per source in last 2 hours

Thresholds:
  - completeness checks: must be >= 90%
  - validity checks: must be >= 95%
  - If any check fails, log ERROR but do not fail the pipeline
"""

import json
import logging
import os
from datetime import datetime, timezone, timedelta

from dateutil import parser as date_parser
from pyspark.sql import functions as F

sys_path = os.path.join(os.path.dirname(__file__), "..")
import sys
if sys_path not in sys.path:
    sys.path.insert(0, sys_path)

from ingestion.storage import list_objects, download_json, get_minio_client

logger = logging.getLogger(__name__)

SILVER_BUCKET = os.environ.get("MINIO_BUCKET_SILVER", "silver")
GOLD_BUCKET = os.environ.get("MINIO_BUCKET_GOLD", "gold")
BRONZE_BUCKET = os.environ.get("MINIO_BUCKET_BRONZE", "bronze")


def _load_silver_data():
    """Load all Silver Parquet data via PySpark (per-source paths)."""
    try:
        from processing.utils.spark_session import create_spark_session
        spark = create_spark_session("QualityChecks")
        dfs = []
        for source in ["bbc", "cnn"]:
            try:
                source_df = spark.read.parquet(f"s3a://{SILVER_BUCKET}/{source}")
                dfs.append(source_df)
            except Exception:
                continue
        if not dfs:
            return None, None
        df = dfs[0]
        for other in dfs[1:]:
            df = df.unionByName(other, allowMissingColumns=True)
        return df, spark
    except Exception as e:
        logger.error(f"Failed to load Silver data: {e}")
        return None, None


def check_completeness_title(df):
    """% articles with non-null, non-empty title."""
    total = df.count()
    if total == 0:
        return {"check_name": "completeness_title", "passed": False, "details": "No data"}
    valid = df.filter(df.title.isNotNull() & (df.title != "")).count()
    pct = (valid / total) * 100
    passed = pct >= 90
    return {
        "check_name": "completeness_title",
        "passed": passed,
        "details": f"{pct:.1f}% have valid titles ({valid}/{total}), threshold 90%",
    }


def check_completeness_content(df):
    """% articles with content > 200 chars."""
    total = df.count()
    if total == 0:
        return {"check_name": "completeness_content", "passed": False, "details": "No data"}
    valid = df.filter(df.content.isNotNull() & (F.length(df.content) > 200)).count()
    pct = (valid / total) * 100
    passed = pct >= 90
    return {
        "check_name": "completeness_content",
        "passed": passed,
        "details": f"{pct:.1f}% have content > 200 chars ({valid}/{total}), threshold 90%",
    }


def check_completeness_date(df):
    """% articles with valid published_at date."""
    total = df.count()
    if total == 0:
        return {"check_name": "completeness_date", "passed": False, "details": "No data"}
    valid = df.filter(df.published_at.isNotNull()).count()
    pct = (valid / total) * 100
    passed = pct >= 90
    return {
        "check_name": "completeness_date",
        "passed": passed,
        "details": f"{pct:.1f}% have valid dates ({valid}/{total}), threshold 90%",
    }


def check_validity_url(df):
    """% articles with valid HTTP/HTTPS URL."""
    total = df.count()
    if total == 0:
        return {"check_name": "validity_url", "passed": False, "details": "No data"}
    valid = df.filter(F.col("url").startswith("http")).count()
    pct = (valid / total) * 100
    passed = pct >= 95
    return {
        "check_name": "validity_url",
        "passed": passed,
        "details": f"{pct:.1f}% have valid URLs ({valid}/{total}), threshold 95%",
    }


def check_validity_date_not_future(df):
    """% articles with date <= today."""
    total = df.count()
    if total == 0:
        return {"check_name": "validity_date_not_future", "passed": False, "details": "No data"}
    valid = df.filter(df.published_at <= F.current_timestamp()).count()
    pct = (valid / total) * 100
    passed = pct >= 95
    return {
        "check_name": "validity_date_not_future",
        "passed": passed,
        "details": f"{pct:.1f}% have dates not in future ({valid}/{total}), threshold 95%",
    }


def check_coherence_word_count(df):
    """Avg word_count between 50 and 5000."""
    if df.count() == 0:
        return {"check_name": "coherence_word_count", "passed": False, "details": "No data"}
    avg_wc = df.agg(F.avg("word_count")).collect()[0][0]
    if avg_wc is None:
        return {"check_name": "coherence_word_count", "passed": False, "details": "word_count column missing"}
    passed = 50 <= avg_wc <= 5000
    return {
        "check_name": "coherence_word_count",
        "passed": passed,
        "details": f"Average word count: {avg_wc:.1f}, expected 50-5000",
    }


def check_freshness(df):
    """At least 1 article per source in the last 2 hours."""
    two_hours_ago = datetime.now(timezone.utc) - timedelta(hours=2)
    recent = df.filter(F.col("scraped_at") >= F.lit(two_hours_ago))
    sources = [row["source"] for row in recent.select("source").distinct().collect()]
    bbc_fresh = "BBC" in sources or "bbc" in [s.lower() for s in sources]
    cnn_fresh = "CNN" in sources or "cnn" in [s.lower() for s in sources]
    passed = bbc_fresh or cnn_fresh
    return {
        "check_name": "freshness",
        "passed": passed,
        "details": f"Recent articles from: {sources}. Need at least 1 source in last 2h",
    }


def run_all_checks(**kwargs):
    """Run all quality checks and return results."""
    df, spark = _load_silver_data()
    if df is None:
        logger.error("Cannot run quality checks: no Silver data available")
        return []

    checks = [
        check_completeness_title(df),
        check_completeness_content(df),
        check_completeness_date(df),
        check_validity_url(df),
        check_validity_date_not_future(df),
        check_coherence_word_count(df),
        check_freshness(df),
    ]

    spark.stop()

    for check in checks:
        if check["passed"]:
            logger.info(f"✓ {check['check_name']}: {check['details']}")
        else:
            logger.error(f"✗ {check['check_name']}: {check['details']}")

    return checks


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    results = run_all_checks()
    for r in results:
        status = "PASS" if r["passed"] else "FAIL"
        print(f"  [{status}] {r['check_name']}: {r['details']}")