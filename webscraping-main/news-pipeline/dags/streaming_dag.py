"""
DAG: news_streaming_simulation
Schedule: */15 * * * * (every 15 minutes)

Tasks:
  1. poll_rss_feeds -> PythonOperator calling stream_ingest
     Tracks last-seen GUIDs to avoid re-processing same articles.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

import sys
import os

sys.path.insert(0, "/opt/airflow/project")

from ingestion.stream_ingest import stream_ingest

default_args = {
    "owner": "news_pipeline",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    "news_streaming_simulation",
    default_args=default_args,
    description="Simulates streaming by polling RSS feeds every 15 minutes",
    schedule="*/15 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["news", "streaming"],
) as dag:

    poll_rss_feeds = PythonOperator(
        task_id="poll_rss_feeds",
        python_callable=stream_ingest,
    )