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
LOGS_DIR = str(PROJECT_ROOT / "logs")


def _prepare_runtime() -> None:
    os.chdir(PROJECT_ROOT)
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))


def _run_id(context) -> str:
    return str(context.get("run_id", "airflow_run"))


def _xcom_count(context, task_id: str, key: str | None = None) -> int:
    """Numeric result returned by an upstream task (0 if unavailable)."""
    try:
        value = context["ti"].xcom_pull(task_ids=task_id)
    except Exception:
        return 0
    if isinstance(value, dict):
        value = value.get(key) if key else None
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _record(run_id: str, order: int, name: str, t0: datetime, rec_in: int, rec_out: int, status: str) -> None:
    from src.monitoring.pipeline_monitor import record_stage_telemetry

    record_stage_telemetry(run_id, order, name, t0, datetime.now(timezone.utc), rec_in, rec_out, status, LOGS_DIR)


def _task_ingest(**context) -> dict:
    _prepare_runtime()
    from src.ingestion.ingestion import run_ingestion

    run_id, t0 = _run_id(context), datetime.now(timezone.utc)
    try:
        res = run_ingestion(config_path=CONFIG_PATH)
    except Exception:
        _record(run_id, 1, "ingestion", t0, 0, 0, "FAILED")
        raise
    rec_in = int(res.get("total", 0)) if isinstance(res, dict) else 0
    rec_out = int(res.get("valid", 0)) if isinstance(res, dict) else 0
    _record(run_id, 1, "ingestion", t0, rec_in, rec_out, "SUCCESS")
    return res if isinstance(res, dict) else {"valid": rec_out}


def _task_clean(**context) -> int:
    _prepare_runtime()
    from src.preprocessing.cleaning import run_cleaning

    run_id, t0 = _run_id(context), datetime.now(timezone.utc)
    rec_in = _xcom_count(context, "ingest_data", "valid")
    try:
        df = run_cleaning(config_path=CONFIG_PATH)
    except Exception:
        _record(run_id, 2, "cleaning", t0, rec_in, 0, "FAILED")
        raise
    rec_out = len(df) if df is not None else 0
    _record(run_id, 2, "cleaning", t0, rec_in, rec_out, "SUCCESS")
    return rec_out


def _task_sentiment(**context) -> int:
    _prepare_runtime()
    from src.ai.sentiment_analysis import run_sentiment_analysis

    run_id, t0 = _run_id(context), datetime.now(timezone.utc)
    rec_in = _xcom_count(context, "clean_data")
    try:
        df = run_sentiment_analysis(config_path=CONFIG_PATH)
    except Exception:
        _record(run_id, 3, "sentiment_analysis", t0, rec_in, 0, "FAILED")
        raise
    rec_out = len(df) if df is not None else 0
    _record(run_id, 3, "sentiment_analysis", t0, rec_in, rec_out, "SUCCESS")
    return rec_out


def _task_transform_warehouse(**context) -> int:
    _prepare_runtime()
    from src.transformations.warehouse_transformer import run_warehouse_transformation

    run_id, t0 = _run_id(context), datetime.now(timezone.utc)
    try:
        tables = run_warehouse_transformation(config_path=CONFIG_PATH)
    except Exception:
        _record(run_id, 4, "warehouse_transformation", t0, 0, 0, "FAILED")
        raise
    fact_rows = len(tables["fact"]) if isinstance(tables, dict) and "fact" in tables else 0
    _record(run_id, 4, "warehouse_transformation", t0, fact_rows, fact_rows, "SUCCESS")
    return fact_rows


def _task_load_azure_sql(**context) -> dict:
    _prepare_runtime()
    from src.database.connection import load_warehouse_to_sql

    run_id, t0 = _run_id(context), datetime.now(timezone.utc)
    rec_in = _xcom_count(context, "transform_warehouse")
    try:
        counts = load_warehouse_to_sql(config_path=CONFIG_PATH, db_config_path=DB_CONFIG_PATH)
    except Exception:
        _record(run_id, 5, "azure_sql_load", t0, rec_in, 0, "FAILED")
        raise
    fact_rows = int(counts.get("fact", 0)) if isinstance(counts, dict) else 0
    _record(run_id, 5, "azure_sql_load", t0, rec_in or fact_rows, fact_rows, "SUCCESS")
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
