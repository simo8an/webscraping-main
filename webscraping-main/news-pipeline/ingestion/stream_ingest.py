"""
Streaming ingestion simulation: polls RSS feeds every N minutes,
stores only new articles in Bronze layer.

Uses a state file to track seen article URLs and avoid reprocessing.
"""

import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ingestion.storage import upload_json, ensure_bucket, get_minio_client
from scraper.rss_reader import read_new_feeds
from scraper.article_parser import parse_article
from scraper.validators import validate_article

import requests

logger = logging.getLogger(__name__)

STATE_FILE = os.environ.get("STREAM_STATE_FILE", "/opt/airflow/data/stream_state.json")
MINIO_BUCKET = os.environ.get("MINIO_BUCKET_BRONZE", "bronze")


def load_state():
    """Load seen URLs from state file."""
    path = Path(STATE_FILE)
    if path.exists():
        with open(path, "r") as f:
            return json.load(f)
    return {"seen_urls": []}


def save_state(state):
    """Save seen URLs to state file."""
    path = Path(STATE_FILE)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        json.dump(state, f)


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


def stream_ingest():
    """Main streaming ingestion: read new RSS articles -> fetch content -> store in Bronze."""
    logger.info("Starting streaming ingestion...")

    # Ensure MinIO buckets exist
    client = get_minio_client()
    for bucket in ["bronze", "silver", "gold"]:
        ensure_bucket(client, bucket)

    # Load state (seen URLs)
    state = load_state()
    seen_urls = set(state.get("seen_urls", []))

    # Read only new articles from RSS feeds
    new_articles = read_new_feeds(seen_urls)
    logger.info(f"Found {len(new_articles)} new articles")

    now = datetime.now(timezone.utc)
    date_path = now.strftime("%Y/%m/%d")
    stored = 0
    skipped = 0

    for article_meta in new_articles:
        source = article_meta.get("source", "unknown").lower()
        url = article_meta.get("url", "")

        # Fetch full article content
        html = fetch_article_content(url)
        if not html:
            logger.warning(f"Skipping {url}: could not fetch content")
            skipped += 1
            seen_urls.add(url)
            continue

        # Extract content using the layered parser
        parsed = parse_article(url, html)
        article = {**article_meta, **parsed}

        # Validate
        is_valid, errors = validate_article(article)
        if not is_valid:
            logger.warning(f"Skipping {url}: validation failed - {errors}")
            skipped += 1
            seen_urls.add(url)
            continue

        # Store in Bronze layer
        key = f"{source}/{date_path}/{uuid.uuid4()}.json"
        upload_json(article, MINIO_BUCKET, key)
        stored += 1
        seen_urls.add(url)

    # Save updated state
    state["seen_urls"] = list(seen_urls)
    save_state(state)

    logger.info(f"Stream ingestion complete: {stored} stored, {skipped} skipped")
    return stored, skipped


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    stored, skipped = stream_ingest()
    print(f"\nResults: {stored} articles stored, {skipped} skipped")