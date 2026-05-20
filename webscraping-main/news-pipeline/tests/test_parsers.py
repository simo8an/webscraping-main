"""Tests for the article parser module."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from scraper.article_parser import (
    extract_json_ld,
    parse_json_ld,
    extract_content_semantic,
    clean_html,
)


class TestJSONLDExtraction(unittest.TestCase):
    def test_single_article(self):
        html = '''
        <html><body>
        <script type="application/ld+json">
        {"@type": "NewsArticle", "headline": "Breaking News", "author": {"name": "Reporter"}}
        </script>
        </body></html>
        '''
        result = extract_json_ld(html)
        self.assertIsNotNone(result)
        self.assertEqual(result["headline"], "Breaking News")

    def test_graph_format(self):
        html = '''
        <html><body>
        <script type="application/ld+json">
        {"@graph": [{"@type": "NewsArticle", "headline": "Graph News"}]}
        </script>
        </body></html>
        '''
        result = extract_json_ld(html)
        self.assertIsNotNone(result)
        self.assertEqual(result["headline"], "Graph News")

    def test_list_format(self):
        html = '''
        <html><body>
        <script type="application/ld+json">
        [{"@type": "NewsArticle", "headline": "List News"}]
        </script>
        </body></html>
        '''
        result = extract_json_ld(html)
        self.assertIsNotNone(result)
        self.assertEqual(result["headline"], "List News")

    def test_no_json_ld(self):
        html = "<html><body><p>Just a paragraph</p></body></html>"
        result = extract_json_ld(html)
        self.assertIsNone(result)

    def test_invalid_json(self):
        html = '<html><body><script type="application/ld+json">{invalid json}</script></body></html>'
        result = extract_json_ld(html)
        self.assertIsNone(result)


class TestSemanticExtraction(unittest.TestCase):
    def test_article_tag(self):
        html = '''
        <html><body>
        <article>
            <h1>Title</h1>
            <p>This is the first paragraph of the article content that is long enough to be meaningful.</p>
            <p>This is the second paragraph that also contains sufficient text to be included in extraction.</p>
        </article>
        </body></html>
        '''
        result = extract_content_semantic(html)
        self.assertIn("first paragraph", result)
        self.assertIn("second paragraph", result)

    def test_no_article_tag(self):
        html = "<html><body><p>Just some text that is way too short.</p></body></html>"
        result = extract_content_semantic(html)
        # Should return empty or very short content
        self.assertTrue(len(result) < 50 or result == "")


class TestCleanHTML(unittest.TestCase):
    def test_strip_tags(self):
        self.assertEqual(clean_html("<p>Hello <b>world</b></p>"), "Hello world")

    def test_empty_input(self):
        self.assertEqual(clean_html(""), "")

    def test_none_input(self):
        self.assertEqual(clean_html(None), "")


class TestParseJsonLd(unittest.TestCase):
    def test_full_article(self):
        data = {
            "@type": "NewsArticle",
            "headline": "Test",
            "description": "Desc",
            "datePublished": "2025-01-01",
            "author": {"name": "Author"},
            "image": {"url": "https://example.com/img.jpg"},
        }
        result = parse_json_ld(data)
        self.assertEqual(result["title"], "Test")
        self.assertEqual(result["author"], "Author")
        self.assertEqual(result["image_url"], "https://example.com/img.jpg")

    def test_string_author(self):
        data = {"@type": "NewsArticle", "author": "String Author"}
        result = parse_json_ld(data)
        self.assertEqual(result["author"], "String Author")

    def test_none_input(self):
        result = parse_json_ld(None)
        self.assertEqual(result, {})


if __name__ == "__main__":
    unittest.main()