from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = os.getenv("PROJECT_ROOT", "/opt/airflow/project" if os.path.isdir("/opt/airflow/project") else "/opt/airflow")
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

logger = logging.getLogger("customer_feedback_dag")
BATCH_SIZE = int(os.getenv("PIPELINE_BATCH_SIZE", "100"))

default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=4),
    "do_xcom_push": False,
}


def _prepare_env() -> None:
    if os.path.isdir(PROJECT_ROOT):
        os.chdir(PROJECT_ROOT)
    os.environ["OMP_NUM_THREADS"] = "2"
    os.environ["TOKENIZERS_PARALLELISM"] = "false"


def task_ingest_bronze() -> None:
    _prepare_env()
    from src.ingestion.ingestion import run_ingestion

    logger.info(f"Running Bronze micro-batch ingestion (batch_size={BATCH_SIZE})...")
    stats = run_ingestion(batch_size=BATCH_SIZE)
    logger.info(f"Bronze completed: {stats}")


def task_clean_silver() -> None:
    _prepare_env()
    from src.preprocessing.cleaning import run_cleaning

    logger.info("Running Silver preprocessing & cleaning...")
    run_cleaning()


def task_ai_sentiment() -> None:
    _prepare_env()
    from src.ai.sentiment_analysis import run_sentiment_analysis

    logger.info("Running Hugging Face AI sentiment analysis on micro-batch...")
    run_sentiment_analysis()


def task_transform_warehouse() -> None:
    _prepare_env()
    from src.transformations.warehouse_transformer import run_warehouse_transformation

    logger.info("Building Star Schema dimensions and fact tables...")
    summary = run_warehouse_transformation()
    logger.info(f"Warehouse transformation summary: {summary}")


def task_load_azure_sql() -> None:
    _prepare_env()
    from src.database.connection import load_warehouse_to_sql

    logger.info("Loading transformed tables to Azure SQL...")
    load_warehouse_to_sql()


def task_update_telemetry() -> None:
    _prepare_env()
    from src.monitoring.pipeline_monitor import (
        analyze_data_quality_errors,
        build_hourly_throughput,
        collect_stage_telemetry,
        upload_monitoring_to_azure_sql,
    )

    collect_stage_telemetry()
    analyze_data_quality_errors()
    build_hourly_throughput()
    upload_monitoring_to_azure_sql()


with DAG(
    dag_id="customer_feedback_ai_pipeline",
    default_args=default_args,
    description="Incremental 100-row micro-batch Customer Feedback AI Pipeline to Azure SQL",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ai", "azure-sql", "data-engineering", "schema-v3.1"],
) as dag:
    ingest_task = PythonOperator(
        task_id="ingest_bronze_microbatch",
        python_callable=task_ingest_bronze,
    )

    clean_task = PythonOperator(
        task_id="clean_silver_layer",
        python_callable=task_clean_silver,
    )

    sentiment_task = PythonOperator(
        task_id="ai_sentiment_scoring",
        python_callable=task_ai_sentiment,
    )

    warehouse_task = PythonOperator(
        task_id="transform_star_schema",
        python_callable=task_transform_warehouse,
    )

    load_cloud_task = PythonOperator(
        task_id="load_to_azure_sql",
        python_callable=task_load_azure_sql,
    )

    telemetry_task = PythonOperator(
        task_id="update_monitoring_telemetry",
        python_callable=task_update_telemetry,
    )

    ingest_task >> clean_task >> sentiment_task >> warehouse_task >> load_cloud_task >> telemetry_task