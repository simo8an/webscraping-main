"""
DAG: news_batch_pipeline
Schedule: @hourly (every hour)

Tasks:
  1. scrape_bbc        -> run BBC spider
  2. scrape_cnn        -> run CNN spider
  3. bronze_to_silver  -> PySpark transformation
  4. silver_to_gold   -> PySpark aggregation
  5. gold_to_postgres  -> Write Gold tables to PostgreSQL (Power BI)
  6. quality_checks   -> Data quality validation

Dependencies:
  scrape_bbc  ─┐
               ├──> bronze_to_silver ──> silver_to_gold ──> gold_to_postgres ──> quality_checks ──> record_lineage
  scrape_cnn  ─┘
"""

import sys
import os
from datetime import datetime, timedelta

sys.path.insert(0, "/opt/airflow/project")

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from governance.lineage import record_lineage

PROJECT_DIR = "/opt/airflow/project"

default_args = {
    "owner": "news_pipeline",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def run_bronze_to_silver(**kwargs):
    """Run bronze_to_silver PySpark job and push row counts to XCom."""
    from processing.bronze_to_silver import bronze_to_silver
    ti = kwargs["ti"]

    input_count, output_count, dropped_count = bronze_to_silver()

    row_counts = {
        "input": input_count or 0,
        "output": output_count or 0,
        "dropped": dropped_count or 0,
    }
    ti.xcom_push(key="row_counts", value=row_counts)
    return row_counts


def run_gold_to_postgres(**kwargs):
    """Write Gold tables to PostgreSQL for Power BI."""
    from processing.gold_to_postgres import gold_to_postgres
    ti = kwargs["ti"]

    results = gold_to_postgres()
    ti.xcom_push(key="postgres_results", value=results)
    return results


def run_quality_checks(**kwargs):
    """Run quality checks and push results to XCom."""
    from quality.checks import run_all_checks
    ti = kwargs["ti"]

    results = run_all_checks()
    ti.xcom_push(key="quality_results", value=results)
    return results


def record_pipeline_lineage(**kwargs):
    """Record lineage after pipeline completes, with real row counts from XCom."""
    ti = kwargs["ti"]
    run_id = kwargs.get("run_id", kwargs.get("dag_run").run_id if kwargs.get("dag_run") else "unknown")

    # Pull actual row counts from bronze_to_silver task via XCom
    row_counts = {"input": 0, "output": 0, "dropped": 0}
    try:
        counts = ti.xcom_pull(task_ids="bronze_to_silver", key="row_counts")
        if counts:
            row_counts = counts
    except Exception:
        pass

    # Pull PostgreSQL write results via XCom
    postgres_status = {}
    try:
        pg_results = ti.xcom_pull(task_ids="gold_to_postgres", key="postgres_results")
        if pg_results:
            postgres_status = {k: v.get("status", "unknown") for k, v in pg_results.items() if isinstance(v, dict)}
    except Exception:
        pass

    # Pull quality check results from quality_checks task via XCom
    quality_results = {}
    try:
        checks = ti.xcom_pull(task_ids="quality_checks", key="quality_results")
        if checks:
            quality_results = {c["check_name"]: c["passed"] for c in checks if isinstance(c, dict)}
    except Exception:
        pass

    record_lineage(
        run_id=run_id,
        source_files=["bronze/bbc", "bronze/cnn"],
        output_files=["silver/bbc", "silver/cnn", "gold/articles_per_day", "gold/articles_per_source",
                       "gold/articles_per_category", "gold/top_keywords"],
        transformations=["strip_html", "normalize_whitespace", "deduplicate", "aggregate", "postgres_write"],
        row_counts=row_counts,
        quality_checks=quality_results,
        extra={"postgres_status": postgres_status} if postgres_status else {},
    )


with DAG(
    "news_batch_pipeline",
    default_args=default_args,
    description="News batch pipeline: scrape -> bronze -> silver -> gold -> postgres",
    schedule="@hourly",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["news", "batch"],
) as dag:

    scrape_bbc = BashOperator(
        task_id="scrape_bbc",
        bash_command=f"cd {PROJECT_DIR}/scraper/scrapy_project && scrapy crawl bbc_spider",
    )

    scrape_cnn = BashOperator(
        task_id="scrape_cnn",
        bash_command=f"cd {PROJECT_DIR}/scraper/scrapy_project && scrapy crawl cnn_spider",
    )

    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=run_bronze_to_silver,
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"spark-submit --master local[2] {PROJECT_DIR}/processing/silver_to_gold.py",
    )

    gold_to_postgres = PythonOperator(
        task_id="gold_to_postgres",
        python_callable=run_gold_to_postgres,
    )

    quality_checks = PythonOperator(
        task_id="quality_checks",
        python_callable=run_quality_checks,
    )

    record_lineage_task = PythonOperator(
        task_id="record_lineage",
        python_callable=record_pipeline_lineage,
    )

    [scrape_bbc, scrape_cnn] >> bronze_to_silver >> silver_to_gold >> gold_to_postgres >> quality_checks >> record_lineage_task