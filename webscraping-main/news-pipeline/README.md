# Big Data News Pipeline

A big data pipeline that scrapes BBC and CNN news articles, processes them through a Medallion architecture (Bronze → Silver → Gold), and orchestrates everything with Apache Airflow and Apache Spark.

## Architecture

```
┌─────────────┐     ┌─────────────┐
│  BBC RSS    │     │  CNN RSS    │
│  Feeds      │     │  Feeds      │
└──────┬──────┘     └──────┬──────┘
       │                    │
       └────────┬───────────┘
                ▼
┌───────────────────────────────┐
│    Scrapy Spiders / RSS       │
│    (JSON-LD + BS4 + newspaper)│
└───────────────┬───────────────┘
                ▼
┌───────────────────────────────┐
│    BRONZE Layer (MinIO)       │
│    Raw JSON articles          │
│    partitioned by source/date │
└───────────────┬───────────────┘
                ▼  PySpark
┌───────────────────────────────┐
│    SILVER Layer (MinIO)       │
│    Cleaned Parquet files      │
│    Deduplicated, normalized   │
└───────────────┬───────────────┘
                ▼  PySpark
┌───────────────────────────────┐
│    GOLD Layer (MinIO)        │
│    Aggregation tables:       │
│    per_day, per_source,      │
│    per_category, top_keywords│
└───────────────────────────────┘
                │
       ┌────────┴────────┐
       ▼                  ▼
┌─────────────┐  ┌──────────────┐
│  Airflow    │  │  Streamlit   │
│  DAGs       │  │  Dashboard   │
└─────────────┘  └──────────────┘
```

## Prerequisites

- **Docker Desktop** (with 8GB+ RAM allocated)
- **10GB** free disk space for Docker images and data
- Internet access (for RSS feeds and Docker image pulls)

## Quick Start

1. **Clone and enter the project:**
   ```bash
   cd news-pipeline
   ```

2. **Configure environment:**
   ```bash
   cp .env.example .env
   # Edit .env to set FERNET_KEY and WEBSERVER_SECRET_KEY
   ```
   Generate a Fernet key:
   ```python
   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```

3. **Build and start:**
   ```bash
   docker-compose build
   docker-compose up -d
   ```

4. **Wait 2-3 minutes**, then access:

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |

## Project Structure

```
news-pipeline/
├── Dockerfile              # Single image: Airflow + Spark + Python
├── docker-compose.yml      # Container orchestration
├── requirements.txt         # Pinned Python dependencies
├── config/                  # Airflow + Spark config
├── scraper/                 # Scrapy spiders + RSS reader
│   ├── scrapy_project/      # Scrapy project (BBC + CNN spiders)
│   ├── rss_reader.py        # Standalone feedparser RSS reader
│   ├── article_parser.py    # Shared parsing (JSON-LD, BS4, newspaper4k)
│   └── validators.py        # Article validation functions
├── ingestion/               # Batch + streaming ingestion
│   ├── batch_ingest.py      # Scrape → Bronze
│   ├── stream_ingest.py     # Poll RSS → Bronze (simulated streaming)
│   └── storage.py           # MinIO client helper
├── processing/              # PySpark transformations
│   ├── bronze_to_silver.py  # Clean raw → Parquet
│   ├── silver_to_gold.py    # Aggregation tables
│   └── utils/               # Spark session, text cleaner, lang detector
├── dags/                    # Airflow DAGs
│   ├── batch_pipeline_dag.py    # Hourly batch pipeline
│   ├── streaming_dag.py         # 15-min RSS polling
│   └── quality_check_dag.py     # Daily quality checks
├── quality/                 # Data quality checks + reports
├── governance/              # Data lineage tracking
├── visualization/           # Streamlit dashboard
├── data/                    # Local data (bronze/silver/gold/warehouse)
├── scripts/                 # Entrypoint, test scripts
└── tests/                   # Unit tests
```

## How to Run a Manual Scrape

```bash
# Enter the Airflow container
docker-compose exec airflow-webserver bash

# Run BBC spider
cd /opt/airflow/project/scraper/scrapy_project && scrapy crawl bbc_spider

# Run CNN spider
scrapy crawl cnn_spider

# Or use the standalone RSS reader
python /opt/airflow/project/scraper/rss_reader.py

# Or use the batch ingestion script
python /opt/airflow/project/ingestion/batch_ingest.py
```

## How to Trigger a DAG Manually

1. Open http://localhost:8080
2. Find the DAG (e.g., `news_batch_pipeline`)
3. Click the "Play" button (▶) on the right side
4. Monitor task progress in the Grid or Graph view

Or via CLI:
```bash
docker-compose exec airflow-webserver airflow dags trigger news_batch_pipeline
```

## Data Flow (Bronze → Silver → Gold)

### Bronze Layer
- **Format:** JSON (one file per article)
- **Path:** `bronze/{source}/{YYYY}/{MM}/{DD}/{uuid}.json`
- **Content:** Raw article data as scraped — title, URL, content, author, date, category, etc.

### Silver Layer
- **Format:** Parquet
- **Path:** `silver/{source}/{YYYY}/{MM}/{DD}/`
- **Transformations applied:**
  - HTML tags stripped from content
  - Whitespace normalized
  - Dates converted to proper timestamps
  - Text fields trimmed/lowercased
  - Deduplicated by URL
  - Content < 200 chars filtered out
  - `word_count` column added
  - `processing_date` column added

### Gold Layer
- **Format:** Parquet
- **Tables:**
  - `articles_per_day` — daily article counts by source
  - `articles_per_source` — total articles, avg word count per source
  - `articles_per_category` — article counts by category and source
  - `top_keywords` — top 100 keywords per day (stopwords removed)

## Troubleshooting

### 1. Docker build fails on Spark download
The Apache mirror may be slow or the version may have changed. Check https://dlcdn.apache.org/spark/ for the latest 3.5.x version and update `SPARK_VERSION` in the Dockerfile.

### 2. Airflow UI not accessible
Wait 2-3 minutes after `docker-compose up`. Check logs: `docker-compose logs airflow-webserver`. Ensure port 8080 is not in use by another service.

### 3. MinIO buckets not created
The `minio-init` container creates buckets. If it fails: `docker-compose logs minio-init`. You can create buckets manually via the MinIO Console at http://localhost:9001.

### 4. Scraper returns 0 articles
BBC/CNN RSS feeds may be temporarily unavailable. Check your internet connection. Try `curl https://feeds.bbci.co.uk/news/rss.xml` to verify feed availability.

### 5. Spark job fails with "Java not found"
The Dockerfile installs OpenJDK 17. If running outside Docker, ensure Java 17+ is installed and `JAVA_HOME` is set.

### 6. SQLAlchemy version conflict
Airflow 2.10.x requires SQLAlchemy < 2.0. If you see SQLAlchemy-related errors, pin it: `pip install 'SQLAlchemy<2.0'`.

### 7. Permission errors on data directory
The Airflow container runs as the `airflow` user. Ensure `./data` and `./logs` directories are writable: `chmod -R 777 data logs` (for development).