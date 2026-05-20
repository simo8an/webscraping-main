"""Language detection utility using langdetect."""

from langdetect import detect, LangDetectException


def detect_language(text):
    """Detect the language of a text string. Returns ISO 639-1 code or 'unknown'."""
    if not text or len(text.strip()) < 10:
        return "unknown"
    try:
        return detect(text[:1000])
    except LangDetectException:
        return "unknown"