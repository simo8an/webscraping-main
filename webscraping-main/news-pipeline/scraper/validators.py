"""Article validation functions used by the Scrapy pipeline and standalone ingestion."""

import logging
import re
from urllib.parse import urlparse

from dateutil import parser as date_parser

logger = logging.getLogger(__name__)

URL_PATTERN = re.compile(r"^https?://\S+$")


def validate_title(title):
    """Title must be non-empty and > 10 characters."""
    if not title or not isinstance(title, str):
        return False, "Title is missing or not a string"
    if len(title.strip()) <= 10:
        return False, f"Title too short ({len(title.strip())} chars): '{title[:50]}'"
    return True, None


def validate_url(url):
    """URL must be a valid HTTP/HTTPS URL."""
    if not url:
        return False, "URL is missing"
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return False, f"Invalid URL scheme/host: {url}"
    return True, None


def validate_date(date_str):
    """Date must be parseable."""
    if not date_str:
        return False, "Date is missing"
    try:
        date_parser.parse(str(date_str))
        return True, None
    except (ValueError, TypeError):
        return False, f"Invalid date: {date_str}"


def validate_content(content, min_length=200):
    """Content must be non-empty and >= min_length characters."""
    if not content or not isinstance(content, str):
        return False, "Content is missing or not a string"
    if len(content.strip()) < min_length:
        return False, f"Content too short ({len(content.strip())} chars, need {min_length})"
    return True, None


def validate_article(article):
    """Run all validations on an article dict. Returns (is_valid, list_of_errors)."""
    errors = []

    ok, err = validate_title(article.get("title"))
    if not ok:
        errors.append(err)

    ok, err = validate_url(article.get("url"))
    if not ok:
        errors.append(err)

    ok, err = validate_date(article.get("published_at"))
    if not ok:
        errors.append(err)

    ok, err = validate_content(article.get("content"))
    if not ok:
        errors.append(err)

    return len(errors) == 0, errors