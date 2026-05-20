import logging

from news_scraper.spiders.base_spider import BaseNewsSpider

logger = logging.getLogger(__name__)


class CNNSpider(BaseNewsSpider):
    name = "cnn_spider"
    source = "CNN"
    rss_urls = [
        "http://rss.cnn.com/rss/cnn_topstories.rss",
        "http://rss.cnn.com/rss/cnn_world.rss",
        "http://rss.cnn.com/rss/cnn_tech.rss",
        "http://rss.cnn.com/rss/money_news_international.rss",
    ]

    def extract_content(self, response, item):
        # Layer 2: BeautifulSoup with semantic selectors
        content = self._extract_paragraphs_from_article(response)

        if not content or len(content) <= 200:
            # CNN uses data-zone-label="article body" or generic article sections
            paragraphs = []
            for p in response.xpath(
                '//*[@data-zone-label="article body"]//p | '
                '//section[@data-zone-label]//p | '
                '//div[contains(@class, "article__content")]//p'
            ):
                text = p.xpath("string()").get("")
                if text and len(text.strip()) > 20:
                    # Filter out paragraphs that are mostly links (ads/related articles)
                    link_chars = sum(len(a.xpath("string()").get("")) for a in p.xpath(".//a"))
                    if link_chars < len(text) * 0.5:
                        paragraphs.append(text.strip())
            content = "\n".join(paragraphs)

        if content and len(content) > 200:
            item["content"] = content
        else:
            # Broader fallback: all <p> inside article that aren't nav/aside
            main_text = response.xpath(
                "//article//p[string-length(normalize-space()) > 20]/text()"
            ).getall()
            if main_text:
                content = "\n".join(t.strip() for t in main_text if t.strip())
                if len(content) > 200:
                    item["content"] = content

        # Extract author if not already set
        if not item.get("author"):
            author_elem = response.xpath(
                '//span[@class="byline__name"]/text() | '
                '//meta[@name="author"]/@content | '
                '//div[contains(@class, "author")]//text()'
            ).get()
            if author_elem:
                item["author"] = author_elem.strip()

        return item