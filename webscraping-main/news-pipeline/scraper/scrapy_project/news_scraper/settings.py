BOT_NAME = "news_scraper"
SPIDER_MODULES = ["news_scraper.spiders"]
NEWSPIDER_MODULE = "news_scraper.spiders"

# ─── Politeness settings ──────────────────────────────────
ROBOTSTXT_OBEY = True
DOWNLOAD_DELAY = 2
RANDOMIZE_DOWNLOAD_DELAY = True
CONCURRENT_REQUESTS = 4
CONCURRENT_REQUESTS_PER_DOMAIN = 2

# ─── User agent rotation ──────────────────────────────────
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
DOWNLOADER_MIDDLEWARES = {
    "news_scraper.middlewares.RotateUserAgentMiddleware": 400,
    "scrapy.downloadermiddlewares.retry.RetryMiddleware": 550,
}

# ─── Retry settings ───────────────────────────────────────
RETRY_ENABLED = True
RETRY_TIMES = 3
RETRY_HTTP_CODES = [500, 502, 503, 504, 408, 429]

# ─── Request timeout ──────────────────────────────────────
DOWNLOAD_TIMEOUT = 30

# ─── Pipelines ────────────────────────────────────────────
ITEM_PIPELINES = {
    "news_scraper.pipelines.ArticleValidationPipeline": 100,
    "news_scraper.pipelines.ArticleStoragePipeline": 200,
}

# ─── Output ───────────────────────────────────────────────
FEEDS = {}

# ─── Logging ──────────────────────────────────────────────
LOG_LEVEL = "INFO"