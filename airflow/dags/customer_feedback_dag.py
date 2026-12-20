"""Airflow DAG for end-to-end AI Customer Feedback Data Pipeline."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = (
    Path("/opt/airflow/project")
    if Path("/opt/airflow/project/src").exists()
    else Path(__file__).resolve().parents[2]
)
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

CONFIG_PATH = str(PROJECT_ROOT / "config" / "config.yaml")
DB_CONFIG_PATH = str(PROJECT_ROOT / "config" / "database.yaml")


def _prepare_runtime() -> None:
    os.chdir(PROJECT_ROOT)
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))


def _task_ingest(**context) -> dict:
    _prepare_runtime()
    from src.ingestion.ingestion import run_ingestion
    from src.monitoring.pipeline_monitor import record_stage_telemetry

    run_id = str(context.get("run_id", "airflow_run"))
    t0 = datetime.now(timezone.utc)
    res = run_ingestion(config_path=CONFIG_PATH)
    rec_in = int(res.get("total", 0)) if isinstance(res, dict) else 0
    rec_out = int(res.get("valid", 0)) if isinstance(res, dict) else 0
    record_stage_telemetry(run_id, 1, "ingestion", t0, datetime.now(timezone.utc), rec_in, rec_out, "SUCCESS", str(PROJECT_ROOT / "logs"))
    return res if isinstance(res, dict) else {"valid": rec_out}


def _task_clean(**context) -> int:
    _prepare_runtime()
    from src.preprocessing.cleaning import run_cleaning
    from src.monitoring.pipeline_monitor import record_stage_telemetry

    run_id = str(context.get("run_id", "airflow_run"))
    t0 = datetime.now(timezone.utc)
    df = run_cleaning(config_path=CONFIG_PATH)
    rec_out = len(df) if df is not None else 0
    record_stage_telemetry(run_id, 2, "cleaning", t0, datetime.now(timezone.utc), rec_out, rec_out, "SUCCESS", str(PROJECT_ROOT / "logs"))
    return rec_out


def _task_sentiment(**context) -> int:
    _prepare_runtime()
    from src.ai.sentiment_analysis import run_sentiment_analysis
    from src.monitoring.pipeline_monitor import record_stage_telemetry

    run_id = str(context.get("run_id", "airflow_run"))
    t0 = datetime.now(timezone.utc)
    df = run_sentiment_analysis(config_path=CONFIG_PATH)
    rec_out = len(df) if df is not None else 0
    record_stage_telemetry(run_id, 3, "sentiment_analysis", t0, datetime.now(timezone.utc), rec_out, rec_out, "SUCCESS", str(PROJECT_ROOT / "logs"))
    return rec_out


def _task_transform_warehouse(**context) -> int:
    _prepare_runtime()
    from src.transformations.warehouse_transformer import run_warehouse_transformation
    from src.monitoring.pipeline_monitor import record_stage_telemetry

    run_id = str(context.get("run_id", "airflow_run"))
    t0 = datetime.now(timezone.utc)
    tables = run_warehouse_transformation(config_path=CONFIG_PATH)
    fact_rows = len(tables["fact"]) if isinstance(tables, dict) and "fact" in tables else 0
    record_stage_telemetry(run_id, 4, "warehouse_transformation", t0, datetime.now(timezone.utc), fact_rows, fact_rows, "SUCCESS", str(PROJECT_ROOT / "logs"))
    return fact_rows


def _task_load_azure_sql(**context) -> dict:
    _prepare_runtime()
    from src.database.connection import load_warehouse_to_sql
    from src.monitoring.pipeline_monitor import record_stage_telemetry

    run_id = str(context.get("run_id", "airflow_run"))
    t0 = datetime.now(timezone.utc)
    counts = load_warehouse_to_sql(config_path=CONFIG_PATH, db_config_path=DB_CONFIG_PATH)
    fact_rows = int(counts.get("fact", 0)) if isinstance(counts, dict) else 0
    record_stage_telemetry(run_id, 5, "azure_sql_load", t0, datetime.now(timezone.utc), fact_rows, fact_rows, "SUCCESS", str(PROJECT_ROOT / "logs"))
    return counts


def _task_update_monitoring(**context) -> dict:
    _prepare_runtime()
    from src.monitoring.pipeline_monitor import upload_monitoring_to_azure_sql

    return upload_monitoring_to_azure_sql(config_path=CONFIG_PATH, db_config_path=DB_CONFIG_PATH)


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="customer_feedback_ai_pipeline",
    default_args=default_args,
    description="Medallion ETL pipeline: Raw -> Bronze -> Silver -> AI Gold -> Star Schema -> Azure SQL",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["customer-feedback", "medallion", "azure-sql"],
) as dag:
    ingest = PythonOperator(task_id="ingest_data", python_callable=_task_ingest)
    clean = PythonOperator(task_id="clean_data", python_callable=_task_clean)
    sentiment = PythonOperator(task_id="analyze_sentiment", python_callable=_task_sentiment)
    transform = PythonOperator(task_id="transform_warehouse", python_callable=_task_transform_warehouse)
    load_sql = PythonOperator(task_id="load_to_azure_sql", python_callable=_task_load_azure_sql)
    telemetry = PythonOperator(task_id="update_monitoring_telemetry", python_callable=_task_update_monitoring)

    ingest >> clean >> sentiment >> transform >> load_sql >> telemetry