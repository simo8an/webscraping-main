import json
import logging
import os
import re
from datetime import datetime, timezone
from urllib.parse import urlparse

from dateutil import parser as date_parser
from langdetect import detect, LangDetectException
from scrapy.exceptions import DropItem

logger = logging.getLogger(__name__)


class ArticleValidationPipeline:
    """Validates article items before storage."""

    def process_item(self, item, spider):
        url = item.get("url", "")

        # Title must exist and be > 10 chars
        title = item.get("title", "")
        if not title or len(title.strip()) <= 10:
            raise DropItem(f"Title too short or missing for {url}: '{title}'")

        # URL must be valid HTTP/HTTPS
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise DropItem(f"Invalid URL: {url}")

        # published_at must be parseable
        published_at = item.get("published_at", "")
        if published_at:
            try:
                date_parser.parse(str(published_at))
            except (ValueError, TypeError):
                raise DropItem(f"Invalid date for {url}: {published_at}")

        # Content must exist and be > 200 chars
        content = item.get("content", "")
        if not content or len(content.strip()) <= 200:
            raise DropItem(f"Content too short or missing for {url} ({len(content)} chars)")

        # Detect language
        try:
            item["language"] = detect(content[:1000])
        except LangDetectException:
            item["language"] = "unknown"

        return item


class ArticleStoragePipeline:
    """Stores validated articles as JSON files."""

    def __init__(self):
        self.output_dir = os.environ.get(
            "SCRAPER_OUTPUT_DIR",
            os.path.join(os.path.dirname(__file__), "..", "..", "..", "data", "bronze"),
        )

    def open_spider(self, spider):
        os.makedirs(self.output_dir, exist_ok=True)

    def process_item(self, item, spider):
        source = item.get("source", "unknown").lower()
        now = datetime.now(timezone.utc)
        date_path = now.strftime("%Y/%m/%d")
        article_dir = os.path.join(self.output_dir, source, date_path)
        os.makedirs(article_dir, exist_ok=True)

        import uuid

        filename = f"{uuid.uuid4()}.json"
        filepath = os.path.join(article_dir, filename)

        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(dict(item), f, ensure_ascii=False, indent=2, default=str)

        logger.info(f"Stored article: {item.get('title', 'N/A')[:50]} -> {filepath}")
        return item