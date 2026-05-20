"""Tests for the processing modules (text cleaner, etc.)."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from processing.utils.text_cleaner import strip_html, normalize_whitespace, clean_text, remove_boilerplate


class TestStripHTML(unittest.TestCase):
    def test_basic_tags(self):
        self.assertEqual(strip_html("<p>Hello</p>"), "Hello")

    def test_nested_tags(self):
        self.assertEqual(strip_html("<div><p>Hello <b>world</b></p></div>"), "Hello world")

    def test_attributes(self):
        self.assertEqual(strip_html('<a href="http://example.com">Link</a>'), "Link")

    def test_empty_string(self):
        self.assertEqual(strip_html(""), "")

    def test_none_input(self):
        self.assertEqual(strip_html(None), "")


class TestNormalizeWhitespace(unittest.TestCase):
    def test_multiple_spaces(self):
        self.assertEqual(normalize_whitespace("hello   world"), "hello world")

    def test_newlines(self):
        self.assertEqual(normalize_whitespace("hello\n\nworld"), "hello world")

    def test_tabs(self):
        self.assertEqual(normalize_whitespace("hello\tworld"), "hello world")

    def test_mixed_whitespace(self):
        self.assertEqual(normalize_whitespace("  hello  \n\t  world  "), "hello world")

    def test_empty_string(self):
        self.assertEqual(normalize_whitespace(""), "")

    def test_none_input(self):
        self.assertEqual(normalize_whitespace(None), "")


class TestCleanText(unittest.TestCase):
    def test_html_and_whitespace(self):
        result = clean_text("<p>Hello   world</p>\n\n<p>More   text</p>")
        self.assertEqual(result, "Hello world More text")


class TestRemoveBoilerplate(unittest.TestCase):
    def test_removes_short_sentences(self):
        text = "This is a long enough sentence to keep. Short. Another good sentence here."
        result = remove_boilerplate(text, min_sentence_length=20)
        self.assertNotIn("Short", result)

    def test_empty_input(self):
        self.assertEqual(remove_boilerplate(""), "")


if __name__ == "__main__":
    unittest.main()