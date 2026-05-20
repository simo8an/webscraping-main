"""Batch ingestion: run scrapers and save raw JSON to Bronze layer in MinIO."""

import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ingestion.storage import upload_json, ensure_bucket, get_minio_client
from scraper.rss_reader import read_all_feeds
from scraper.article_parser import parse_article
from scraper.validators import validate_article

import requests

logger = logging.getLogger(__name__)

MINIO_BUCKET = os.environ.get("MINIO_BUCKET_BRONZE", "bronze")


def fetch_article_content(url, timeout=30):
    """Fetch article HTML content from URL."""
    try:
        response = requests.get(url, timeout=timeout, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                          "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        })
        response.raise_for_status()
        return response.text
    except requests.RequestException as e:
        logger.warning(f"Failed to fetch {url}: {e}")
        return None


def batch_ingest():
    """Main batch ingestion pipeline: RSS feeds -> fetch articles -> store in Bronze."""
    logger.info("Starting batch ingestion...")

    # Ensure MinIO buckets exist
    client = get_minio_client()
    for bucket in ["bronze", "silver", "gold"]:
        ensure_bucket(client, bucket)

    # Read RSS feeds
    articles = read_all_feeds()
    logger.info(f"Found {len(articles)} articles from RSS feeds")

    now = datetime.now(timezone.utc)
    date_path = now.strftime("%Y/%m/%d")
    stored = 0
    skipped = 0

    for article_meta in articles:
        source = article_meta.get("source", "unknown").lower()
        url = article_meta.get("url", "")

        # Fetch full article content
        html = fetch_article_content(url)
        if not html:
            logger.warning(f"Skipping {url}: could not fetch content")
            skipped += 1
            continue

        # Extract content using the layered parser
        parsed = parse_article(url, html)
        article = {**article_meta, **parsed}

        # Validate
        is_valid, errors = validate_article(article)
        if not is_valid:
            logger.warning(f"Skipping {url}: validation failed - {errors}")
            skipped += 1
            continue

        # Store in Bronze layer
        key = f"{source}/{date_path}/{uuid.uuid4()}.json"
        upload_json(article, MINIO_BUCKET, key)
        stored += 1

    logger.info(f"Batch ingestion complete: {stored} stored, {skipped} skipped out of {len(articles)} total")
    return stored, skipped


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    stored, skipped = batch_ingest()
    print(f"\nResults: {stored} articles stored, {skipped} skipped")