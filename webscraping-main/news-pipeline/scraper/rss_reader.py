"""
Standalone RSS feed reader using feedparser.
Used by:
  1. Scrapy spiders (to discover article URLs)
  2. stream_ingest.py (to simulate streaming ingestion)

Returns a list of dicts with: title, url, published_at, category, summary, source
"""

import logging
from datetime import datetime, timezone

import feedparser
import requests

logger = logging.getLogger(__name__)

BBC_FEEDS = {
    "top_stories": "https://feeds.bbci.co.uk/news/rss.xml",
    "world": "https://feeds.bbci.co.uk/news/world/rss.xml",
    "technology": "https://feeds.bbci.co.uk/news/technology/rss.xml",
    "science": "https://feeds.bbci.co.uk/news/science_and_environment/rss.xml",
    "business": "https://feeds.bbci.co.uk/news/business/rss.xml",
}

CNN_FEEDS = {
    "top_stories": "http://rss.cnn.com/rss/cnn_topstories.rss",
    "world": "http://rss.cnn.com/rss/cnn_world.rss",
    "technology": "http://rss.cnn.com/rss/cnn_tech.rss",
    "business": "http://rss.cnn.com/rss/money_news_international.rss",
}

ALL_FEEDS = {"BBC": BBC_FEEDS, "CNN": CNN_FEEDS}


def read_feed(feed_url, source, category="news", timeout=30):
    """Read a single RSS feed and return list of article dicts."""
    try:
        response = requests.get(feed_url, timeout=timeout, headers={
            "User-Agent": "NewsPipeline/1.0 (research; +https://github.com/newspipeline)"
        })
        response.raise_for_status()
    except requests.RequestException as e:
        logger.error(f"Failed to fetch RSS feed {feed_url}: {e}")
        return []

    feed = feedparser.parse(response.text)
    articles = []

    for entry in feed.entries:
        url = getattr(entry, "link", None)
        if not url:
            continue

        article = {
            "title": getattr(entry, "title", ""),
            "url": url,
            "published_at": getattr(entry, "published", "") or getattr(entry, "updated", ""),
            "category": category,
            "summary": getattr(entry, "summary", ""),
            "source": source,
            "scraped_at": datetime.now(timezone.utc).isoformat(),
            "tags": [tag.term for tag in getattr(entry, "tags", []) if hasattr(tag, "term")],
        }
        articles.append(article)

    return articles


def read_all_feeds():
    """Read all configured RSS feeds from BBC and CNN."""
    all_articles = []
    for source, feeds in ALL_FEEDS.items():
        for category, url in feeds.items():
            logger.info(f"Reading {source} {category} feed: {url}")
            articles = read_feed(url, source, category)
            logger.info(f"  Found {len(articles)} articles")
            all_articles.extend(articles)
    return all_articles


def read_new_feeds(seen_urls=None):
    """Read feeds and return only articles not in seen_urls set."""
    if seen_urls is None:
        seen_urls = set()
    all_articles = read_all_feeds()
    new_articles = [a for a in all_articles if a["url"] not in seen_urls]
    logger.info(f"Total: {len(all_articles)}, New: {len(new_articles)}")
    return new_articles


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    articles = read_all_feeds()
    print(f"\nTotal articles found: {len(articles)}")
    for a in articles[:5]:
        print(f"  [{a['source']}] {a['title'][:60]}... ({a['url']})")