"""Tests for the scraper modules."""

import json
import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from scraper.validators import validate_title, validate_url, validate_date, validate_content, validate_article
from scraper.article_parser import extract_json_ld, parse_json_ld, clean_html


class TestValidators(unittest.TestCase):
    def test_validate_title_valid(self):
        ok, err = validate_title("This is a valid news headline")
        self.assertTrue(ok)
        self.assertIsNone(err)

    def test_validate_title_too_short(self):
        ok, err = validate_title("Short")
        self.assertFalse(ok)
        self.assertIn("too short", err)

    def test_validate_title_none(self):
        ok, err = validate_title(None)
        self.assertFalse(ok)

    def test_validate_url_valid(self):
        ok, err = validate_url("https://www.bbc.com/news/world")
        self.assertTrue(ok)

    def test_validate_url_invalid(self):
        ok, err = validate_url("ftp://invalid.com")
        self.assertFalse(ok)

    def test_validate_date_valid(self):
        ok, err = validate_date("2025-01-15T10:30:00Z")
        self.assertTrue(ok)

    def test_validate_date_invalid(self):
        ok, err = validate_date("not-a-date")
        self.assertFalse(ok)

    def test_validate_content_valid(self):
        ok, err = validate_content("A" * 300)
        self.assertTrue(ok)

    def test_validate_content_too_short(self):
        ok, err = validate_content("Short content")
        self.assertFalse(ok)

    def test_validate_article_full(self):
        article = {
            "title": "Breaking News: Something Important Happened",
            "url": "https://www.bbc.com/news/article-123",
            "published_at": "2025-01-15T10:30:00Z",
            "content": "A" * 500,
        }
        ok, errors = validate_article(article)
        self.assertTrue(ok)
        self.assertEqual(len(errors), 0)

    def test_validate_article_missing_fields(self):
        article = {"title": "", "url": "", "content": ""}
        ok, errors = validate_article(article)
        self.assertFalse(ok)
        self.assertGreater(len(errors), 0)


class TestArticleParser(unittest.TestCase):
    def test_extract_json_ld_news_article(self):
        html = '''
        <html><body>
        <script type="application/ld+json">
        {"@type": "NewsArticle", "headline": "Test Headline", "author": {"name": "John"}, "datePublished": "2025-01-15"}
        </script>
        </body></html>
        '''
        result = extract_json_ld(html)
        self.assertIsNotNone(result)
        self.assertEqual(result["headline"], "Test Headline")

    def test_extract_json_ld_no_data(self):
        html = "<html><body><p>No structured data</p></body></html>"
        result = extract_json_ld(html)
        self.assertIsNone(result)

    def test_parse_json_ld(self):
        ld_data = {
            "@type": "NewsArticle",
            "headline": "Test Title",
            "description": "Test description",
            "datePublished": "2025-01-15",
            "author": {"name": "Jane Doe"},
            "image": {"url": "https://example.com/img.jpg"},
        }
        result = parse_json_ld(ld_data)
        self.assertEqual(result["title"], "Test Title")
        self.assertEqual(result["author"], "Jane Doe")
        self.assertEqual(result["summary"], "Test description")

    def test_clean_html(self):
        self.assertEqual(clean_html("<p>Hello <b>world</b></p>"), "Hello world")
        self.assertEqual(clean_html(""), "")


if __name__ == "__main__":
    unittest.main()