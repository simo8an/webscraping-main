import json
import logging
from abc import abstractmethod
from datetime import datetime, timezone

import feedparser
import scrapy

from news_scraper.items import NewsArticleItem

logger = logging.getLogger(__name__)


class BaseNewsSpider(scrapy.Spider):
    """Abstract base class for all news spiders.

    Strategy:
    1. Fetch RSS feed URL -> get list of article URLs + basic metadata
    2. For each article URL -> fetch full page
    3. Try extraction in order: JSON-LD -> BeautifulSoup semantic -> newspaper4k
    4. Validate result -> yield item OR log and skip

    All subclasses MUST implement:
      - name: str
      - source: str
      - rss_urls: list[str]
      - parse_article_page(response, item): fills in content + author
    """

    source = None
    rss_urls = []

    def start_requests(self):
        for rss_url in self.rss_urls:
            yield scrapy.Request(
                rss_url,
                callback=self.parse_rss,
                errback=self.handle_rss_error,
                meta={"rss_url": rss_url},
            )

    def parse_rss(self, response):
        feed = feedparser.parse(response.text)
        category = self._extract_category_from_feed(feed, response.meta.get("rss_url", ""))

        for entry in feed.entries:
            url = getattr(entry, "link", None)
            if not url:
                continue

            item = NewsArticleItem()
            item["url"] = url
            item["title"] = getattr(entry, "title", "")
            item["summary"] = getattr(entry, "summary", "")
            item["category"] = category
            item["source"] = self.source
            item["scraped_at"] = datetime.now(timezone.utc).isoformat()

            published = getattr(entry, "published", None) or getattr(entry, "updated", None)
            if published:
                item["published_at"] = published

            item["image_url"] = self._extract_image_from_feed_entry(entry)
            item["tags"] = [tag.term for tag in getattr(entry, "tags", []) if hasattr(tag, "term")]

            yield scrapy.Request(
                url,
                callback=self.parse_article_page,
                errback=self.handle_article_error,
                meta={"item": item},
            )

    def parse_article_page(self, response):
        """Common extraction: JSON-LD first, then delegate to subclass."""
        item = response.meta["item"]

        # Layer 1: Try JSON-LD structured data
        json_ld_data = self._extract_json_ld(response)
        if json_ld_data:
            self._fill_from_json_ld(item, json_ld_data)

        # Delegate to subclass for source-specific extraction
        item = self.extract_content(response, item)

        if item.get("content") and len(item.get("content", "")) > 200:
            yield item
        else:
            # Layer 3: Try newspaper4k as fallback
            item = self._extract_with_newspaper(item, response)
            if item.get("content") and len(item.get("content", "")) > 200:
                yield item
            else:
                logger.warning(f"Failed to extract content for {item.get('url', 'unknown')}")

    @abstractmethod
    def extract_content(self, response, item):
        """Subclass-specific content extraction."""
        pass

    def _extract_json_ld(self, response):
        scripts = response.xpath('//script[@type="application/ld+json"]/text()').getall()
        for script_text in scripts:
            try:
                data = json.loads(script_text)
                if isinstance(data, list):
                    for item in data:
                        if isinstance(item, dict) and item.get("@type") in (
                            "NewsArticle",
                            "Article",
                            "ReportageNewsArticle",
                        ):
                            return item
                elif isinstance(data, dict):
                    if data.get("@type") in ("NewsArticle", "Article", "ReportageNewsArticle"):
                        return data
                    # Handle @graph
                    graph = data.get("@graph", [])
                    for g in graph:
                        if isinstance(g, dict) and g.get("@type") in (
                            "NewsArticle",
                            "Article",
                            "ReportageNewsArticle",
                        ):
                            return g
            except (json.JSONDecodeError, TypeError):
                continue
        return None

    def _fill_from_json_ld(self, item, ld_data):
        if not item.get("title"):
            item["title"] = ld_data.get("headline", "")
        if not item.get("author"):
            author = ld_data.get("author", {})
            if isinstance(author, dict):
                item["author"] = author.get("name", "")
            elif isinstance(author, list) and author:
                item["author"] = author[0].get("name", "") if isinstance(author[0], dict) else str(author[0])
            elif isinstance(author, str):
                item["author"] = author
        if not item.get("published_at"):
            item["published_at"] = ld_data.get("datePublished", "")
        if not item.get("image_url"):
            image = ld_data.get("image", {})
            if isinstance(image, dict):
                item["image_url"] = image.get("url", "")
            elif isinstance(image, str):
                item["image_url"] = image
        if not item.get("summary"):
            item["summary"] = ld_data.get("description", "")

    def _extract_with_newspaper(self, item, response):
        """Layer 3: Use newspaper4k as fallback content extractor."""
        try:
            from newspaper import Article

            article = Article(item.get("url", ""))
            article.set_html(response.text)
            article.parse()
            if article.text and len(article.text) > 200:
                item["content"] = article.text
                if not item.get("author"):
                    item["author"] = ", ".join(article.authors) if article.authors else None
                if not item.get("title"):
                    item["title"] = article.title
        except Exception as e:
            logger.warning(f"newspaper4k failed for {item.get('url', 'unknown')}: {e}")
        return item

    def _extract_category_from_feed(self, feed, rss_url):
        for tag in getattr(feed, "tags", []):
            if hasattr(tag, "term"):
                return tag.term
        url_lower = rss_url.lower()
        if "tech" in url_lower:
            return "technology"
        if "world" in url_lower:
            return "world"
        if "business" in url_lower:
            return "business"
        if "science" in url_lower:
            return "science"
        if "environment" in url_lower:
            return "science"
        return "news"

    def _extract_image_from_feed_entry(self, entry):
        media_content = getattr(entry, "media_content", [])
        if media_content:
            return media_content[0].get("url", "")
        media_thumbnail = getattr(entry, "media_thumbnail", [])
        if media_thumbnail:
            return media_thumbnail[0].get("url", "")
        return None

    def handle_rss_error(self, failure):
        logger.error(f"RSS feed request failed: {failure.request.url} - {failure.value}")

    def handle_article_error(self, failure):
        logger.error(f"Article request failed: {failure.request.url} - {failure.value}")

    def _extract_paragraphs_from_article(self, response, selectors=None):
        """Extract text from article tag using semantic selectors only."""
        paragraphs = []
        article = response.xpath("//article")
        if article:
            for p in article.xpath(".//p"):
                text = p.xpath("string()").get("")
                if text and len(text.strip()) > 20:
                    paragraphs.append(text.strip())
        if not paragraphs and selectors:
            for sel in selectors:
                for p in response.css(sel):
                    text = p.xpath("string()").get("")
                    if text and len(text.strip()) > 20:
                        paragraphs.append(text.strip())
        return "\n".join(paragraphs)