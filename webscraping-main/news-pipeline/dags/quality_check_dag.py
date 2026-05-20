"""
DAG: news_quality_checks
Schedule: @daily (once per day)

Tasks:
  1. run_quality_checks -> PythonOperator calling quality checks
  2. generate_report    -> PythonOperator generating quality report
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

import sys
import os

sys.path.insert(0, "/opt/airflow/project")

from quality.checks import run_all_checks
from quality.report import generate_quality_report

default_args = {
    "owner": "news_pipeline",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "news_quality_checks",
    default_args=default_args,
    description="Daily data quality checks on Silver/Gold layers",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["news", "quality"],
) as dag:

    run_checks = PythonOperator(
        task_id="run_quality_checks",
        python_callable=run_all_checks,
    )

    generate_report_task = PythonOperator(
        task_id="generate_report",
        python_callable=generate_quality_report,
    )

    run_checks >> generate_report_task