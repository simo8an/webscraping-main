"""Quick test script for scrapers. Run: python scripts/test_scraper.py"""

import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from scraper.rss_reader import read_all_feeds
from scraper.validators import validate_article


def test_scraper():
    print("=" * 60)
    print("Testing News Pipeline RSS Scraper")
    print("=" * 60)

    articles = read_all_feeds()

    print(f"\nTotal articles found: {len(articles)}")
    print("-" * 60)

    bbc_articles = [a for a in articles if a["source"] == "BBC"]
    cnn_articles = [a for a in articles if a["source"] == "CNN"]

    print(f"BBC articles: {len(bbc_articles)}")
    print(f"CNN articles: {len(cnn_articles)}")

    print("\n--- Sample BBC Articles ---")
    for a in bbc_articles[:5]:
        print(f"  Title: {a['title'][:70]}...")
        print(f"  URL: {a['url']}")
        print(f"  Published: {a.get('published_at', 'N/A')}")
        print(f"  Category: {a.get('category', 'N/A')}")
        ok, errors = validate_article(a)
        print(f"  Valid: {ok}" + (f" (errors: {errors})" if errors else ""))
        print()

    print("--- Sample CNN Articles ---")
    for a in cnn_articles[:5]:
        print(f"  Title: {a['title'][:70]}...")
        print(f"  URL: {a['url']}")
        print(f"  Published: {a.get('published_at', 'N/A')}")
        print(f"  Category: {a.get('category', 'N/A')}")
        ok, errors = validate_article(a)
        print(f"  Valid: {ok}" + (f" (errors: {errors})" if errors else ""))
        print()

    # Check minimum requirements
    success = True
    if len(bbc_articles) < 5:
        print(f"FAIL: Expected >= 5 BBC articles, got {len(bbc_articles)}")
        success = False
    else:
        print(f"OK: Got {len(bbc_articles)} BBC articles (>= 5)")

    if len(cnn_articles) < 5:
        print(f"FAIL: Expected >= 5 CNN articles, got {len(cnn_articles)}")
        success = False
    else:
        print(f"OK: Got {len(cnn_articles)} CNN articles (>= 5)")

    if success:
        print("\n✓ Scraper test PASSED")
    else:
        print("\n✗ Scraper test FAILED")

    return success


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO)
    test_scraper()