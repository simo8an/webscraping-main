"""Text cleaning utilities for the news pipeline."""

import re


def strip_html(text):
    """Remove all HTML tags from text."""
    if not text:
        return ""
    return re.sub(r"<[^>]+>", "", text)


def normalize_whitespace(text):
    """Collapse multiple spaces and newlines into single spaces."""
    if not text:
        return ""
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def clean_text(text):
    """Full text cleaning pipeline: strip HTML + normalize whitespace."""
    text = strip_html(text)
    text = normalize_whitespace(text)
    return text


def remove_boilerplate(text, min_sentence_length=20):
    """Remove short boilerplate sentences (common in news articles)."""
    if not text:
        return ""
    sentences = text.split(".")
    cleaned = [s.strip() for s in sentences if len(s.strip()) >= min_sentence_length]
    return ". ".join(cleaned)