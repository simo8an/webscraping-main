"""
Shared parsing logic for article content extraction.
Extraction strategy (in order of reliability):
  1. JSON-LD structured data (most stable)
  2. BeautifulSoup with semantic selectors (article, data-testid, itemprop)
  3. newspaper4k (content extraction fallback)
"""

import json
import logging
import re

from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)


def extract_json_ld(html_content):
    """Extract JSON-LD structured data from HTML."""
    soup = BeautifulSoup(html_content, "lxml")
    scripts = soup.find_all("script", {"type": "application/ld+json"})
    for script in scripts:
        try:
            data = json.loads(script.string)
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


def parse_json_ld(ld_data):
    """Extract fields from JSON-LD data into a normalized dict."""
    result = {}
    if not ld_data:
        return result

    result["title"] = ld_data.get("headline", "")
    result["summary"] = ld_data.get("description", "")
    result["published_at"] = ld_data.get("datePublished", "")

    author = ld_data.get("author", "")
    if isinstance(author, dict):
        result["author"] = author.get("name", "")
    elif isinstance(author, list) and author:
        result["author"] = author[0].get("name", "") if isinstance(author[0], dict) else str(author[0])
    elif isinstance(author, str):
        result["author"] = author

    image = ld_data.get("image", {})
    if isinstance(image, dict):
        result["image_url"] = image.get("url", "")
    elif isinstance(image, str):
        result["image_url"] = image

    return result


def extract_content_semantic(html_content):
    """Extract article content using semantic HTML selectors (no class-based)."""
    soup = BeautifulSoup(html_content, "lxml")
    paragraphs = []

    # Try <article> tag first
    article = soup.find("article")
    if article:
        for p in article.find_all("p"):
            text = p.get_text(strip=True)
            if len(text) > 20:
                # Filter out paragraphs that are mostly links (ads)
                link_text = sum(len(a.get_text()) for a in p.find_all("a"))
                if link_text < len(text) * 0.5:
                    paragraphs.append(text)

    if not paragraphs:
        # Try <main> tag
        main = soup.find("main")
        if main:
            for p in main.find_all("p"):
                text = p.get_text(strip=True)
                if len(text) > 20:
                    paragraphs.append(text)

    return "\n".join(paragraphs)


def extract_with_newspaper(url, html_content=None):
    """Use newspaper4k to extract article content."""
    try:
        from newspaper import Article

        article = Article(url)
        if html_content:
            article.set_html(html_content)
        else:
            article.download()
        article.parse()

        return {
            "title": article.title,
            "content": article.text,
            "authors": article.authors,
            "publish_date": article.publish_date,
            "image_url": article.top_image,
        }
    except Exception as e:
        logger.warning(f"newspaper4k extraction failed for {url}: {e}")
        return {}


def clean_html(text):
    """Remove HTML tags and normalize whitespace."""
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", "", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def parse_article(url, html_content=None):
    """Full article extraction pipeline with fallback chain.

    1. Try JSON-LD
    2. Try semantic BeautifulSoup
    3. Try newspaper4k
    """
    result = {"url": url}

    # Layer 1: JSON-LD
    ld_data = extract_json_ld(html_content) if html_content else None
    if ld_data:
        result.update(parse_json_ld(ld_data))

    # Layer 2: Semantic BeautifulSoup
    if html_content and (not result.get("content") or len(result.get("content", "")) <= 200):
        content = extract_content_semantic(html_content)
        if content and len(content) > 200:
            result["content"] = content

    # Layer 3: newspaper4k fallback
    if not result.get("content") or len(result.get("content", "")) <= 200:
        np_result = extract_with_newspaper(url, html_content)
        if np_result.get("content") and len(np_result["content"]) > 200:
            result.setdefault("content", np_result["content"])
            if not result.get("title"):
                result["title"] = np_result.get("title", "")
            if not result.get("author"):
                result["author"] = ", ".join(np_result.get("authors", []))

    return result