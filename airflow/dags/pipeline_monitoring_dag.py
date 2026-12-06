from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = os.getenv("PROJECT_ROOT", "/opt/airflow/project" if os.path.isdir("/opt/airflow/project") else "/opt/airflow")
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)


def _prepare_env() -> None:
    if os.path.isdir(PROJECT_ROOT):
        os.chdir(PROJECT_ROOT)


def task_m1_telemetry() -> None:
    _prepare_env()
    from src.monitoring.pipeline_monitor import collect_stage_telemetry
    collect_stage_telemetry()


def task_m2_errors() -> None:
    _prepare_env()
    from src.monitoring.pipeline_monitor import analyze_data_quality_errors
    analyze_data_quality_errors()


def task_m3_throughput() -> None:
    _prepare_env()
    from src.monitoring.pipeline_monitor import build_hourly_throughput
    build_hourly_throughput()


def task_m4_upload_cloud() -> None:
    _prepare_env()
    from src.monitoring.pipeline_monitor import upload_monitoring_to_azure_sql
    upload_monitoring_to_azure_sql()


default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=2),
    "do_xcom_push": False,
}

with DAG(
    dag_id="pipeline_performance_monitoring",
    default_args=default_args,
    description="Observability Pipeline: Collects stage runtimes, rejected rows & throughput -> Azure SQL",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["data-engineering", "observability", "monitoring", "azure-sql"],
) as dag:
    m1_telemetry = PythonOperator(
        task_id="collect_stage_telemetry",
        python_callable=task_m1_telemetry,
    )

    m2_errors = PythonOperator(
        task_id="analyze_data_quality_errors",
        python_callable=task_m2_errors,
    )

    m3_throughput = PythonOperator(
        task_id="build_hourly_throughput",
        python_callable=task_m3_throughput,
    )

    m4_upload_cloud = PythonOperator(
        task_id="upload_monitoring_to_azure_sql",
        python_callable=task_m4_upload_cloud,
    )

    [m1_telemetry, m2_errors, m3_throughput] >> m4_upload_cloud
