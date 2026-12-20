"""Airflow DAG for pipeline observability and Azure SQL monitoring sync."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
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
FAILED_DIR = str(PROJECT_ROOT / "data" / "failed")


def _prepare_runtime() -> None:
    os.chdir(PROJECT_ROOT)
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))


def _task_collect_telemetry() -> int:
    _prepare_runtime()
    from src.monitoring.pipeline_monitor import collect_stage_telemetry

    return len(collect_stage_telemetry(log_dir=LOGS_DIR))


def _task_analyze_errors() -> int:
    _prepare_runtime()
    from src.monitoring.pipeline_monitor import analyze_data_quality_errors

    return len(analyze_data_quality_errors(failed_dir=FAILED_DIR, log_dir=LOGS_DIR))


def _task_build_throughput() -> int:
    _prepare_runtime()
    from src.monitoring.pipeline_monitor import build_hourly_throughput

    return len(build_hourly_throughput(config_path=CONFIG_PATH))


def _task_upload_monitoring() -> dict:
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
    dag_id="pipeline_performance_monitoring",
    default_args=default_args,
    description="Collect stage telemetry, data quality errors, hourly throughput, and sync to Azure SQL",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["monitoring", "observability", "azure-sql"],
) as dag:
    collect = PythonOperator(task_id="collect_stage_telemetry", python_callable=_task_collect_telemetry)
    errors = PythonOperator(task_id="analyze_data_quality_errors", python_callable=_task_analyze_errors)
    throughput = PythonOperator(task_id="build_hourly_throughput", python_callable=_task_build_throughput)
    upload = PythonOperator(task_id="upload_monitoring_to_azure_sql", python_callable=_task_upload_monitoring)

    [collect, errors, throughput] >> upload