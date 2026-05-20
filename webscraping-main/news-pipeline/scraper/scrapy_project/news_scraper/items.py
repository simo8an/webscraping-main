import scrapy


class NewsArticleItem(scrapy.Item):
    title = scrapy.Field()
    url = scrapy.Field()
    author = scrapy.Field()
    published_at = scrapy.Field()
    category = scrapy.Field()
    content = scrapy.Field()
    summary = scrapy.Field()
    language = scrapy.Field()
    source = scrapy.Field()
    scraped_at = scrapy.Field()
    image_url = scrapy.Field()
    tags = scrapy.Field()