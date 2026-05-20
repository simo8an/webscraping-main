import logging

from news_scraper.spiders.base_spider import BaseNewsSpider

logger = logging.getLogger(__name__)


class BBCSpider(BaseNewsSpider):
    name = "bbc_spider"
    source = "BBC"
    rss_urls = [
        "https://feeds.bbci.co.uk/news/rss.xml",
        "https://feeds.bbci.co.uk/news/world/rss.xml",
        "https://feeds.bbci.co.uk/news/technology/rss.xml",
        "https://feeds.bbci.co.uk/news/science_and_environment/rss.xml",
        "https://feeds.bbci.co.uk/news/business/rss.xml",
    ]

    def extract_content(self, response, item):
        # Layer 2: BeautifulSoup with semantic selectors
        # BBC uses <article> and <main> with data-testid attributes
        content = self._extract_paragraphs_from_article(response)

        if not content or len(content) <= 200:
            # Try data-testid based selectors (more stable than classes)
            paragraphs = []
            for p in response.xpath('//*[@data-testid="card-headline"]/..//p | //main//p'):
                text = p.xpath("string()").get("")
                if text and len(text.strip()) > 20:
                    paragraphs.append(text.strip())
            content = "\n".join(paragraphs)

        if content and len(content) > 200:
            item["content"] = content
        else:
            # Try broader <main> tag extraction
            main_text = response.xpath("//main//p[string-length(normalize-space()) > 20]/text()").getall()
            if main_text:
                content = "\n".join(t.strip() for t in main_text if t.strip())
                if len(content) > 200:
                    item["content"] = content

        # Extract author if not already set
        if not item.get("author"):
            author_elem = response.xpath(
                '//*[@data-testid="byline-name"]/text() | '
                '//span[@data-testid="author"]/text() | '
                '//p[contains(@class, "author")]/text()'
            ).get()
            if author_elem:
                item["author"] = author_elem.strip()

        return item