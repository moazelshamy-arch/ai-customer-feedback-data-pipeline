# AI-Enhanced Customer Feedback Data Pipeline

An end-to-end, automated data engineering and NLP analytics pipeline built on **Medallion Architecture (`Raw -> Bronze -> Silver -> Gold`)**, orchestrated with **Apache Airflow** in **Docker**, stored in **Azure SQL Database (Star Schema v3.1)**, and visualized in **Power BI**.

![Python](https://img.shields.io/badge/Python-3.10+-blue?logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.x-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Hugging Face](https://img.shields.io/badge/Hugging%20Face-XLM--RoBERTa-FFD21E?logo=huggingface&logoColor=black)
![Azure SQL](https://img.shields.io/badge/Azure%20SQL-Star%20Schema%20v3.1-0078D4?logo=microsoftazure&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-Analytics%20%26%20Observability-F2C811?logo=powerbi&logoColor=black)

---

## 1. End-to-End Architecture

```text
[Raw Reviews & Product Catalog]
              │
              ▼  (Incremental 100-row Micro-Batch + State Tracking)
    ┌───────────────────┐
    │   Bronze Layer    │  Schema validation & streaming catalog enrichment
    └─────────┬─────────┘
              ▼
    ┌───────────────────┐
    │   Silver Layer    │  Deduplication, text normalization & quality filtering
    └─────────┬─────────┘
              ▼
    ┌───────────────────┐
    │  AI Enrichment    │  Hugging Face XLM-RoBERTa Sentiment + Issue Tagging
    └─────────┬─────────┘
              ▼
    ┌───────────────────┐
    │    Gold Layer     │  Star Schema v3.1 (Dim_Product, Dim_Date, Fact_Feedback)
    └─────────┬─────────┘
              ▼
    ┌───────────────────┐        ┌──────────────────────────────────────────┐
    │  Azure SQL Cloud  │◄───────┤ Dual-DAG Airflow Orchestration (*/5 min) │
    └─────────┬─────────┘        │  1. customer_feedback_ai_pipeline        │
              │                  │  2. pipeline_performance_monitoring      │
              ▼                  └──────────────────────────────────────────┘
    ┌───────────────────┐
    │ Power BI Dashboard│  Customer Sentiment Analytics & Pipeline Observability
    └───────────────────┘
```

---

## 2. How the Pipeline Works (Code Walkthrough)

The system runs on a **Dual-DAG Architecture** scheduled every 5 minutes (`*/5 * * * *`) with `max_active_runs=1` to ensure memory safety and zero overlapping runs.

### A. Main ETL & AI Pipeline (`customer_feedback_ai_pipeline`)
Defined in `airflow/dags/customer_feedback_dag.py`, this DAG executes **6 sequential stages**:

```python
with DAG(
    dag_id="customer_feedback_ai_pipeline",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ai", "azure-sql", "data-engineering", "schema-v3.1"],
) as dag:
    # 1. Bronze: Incremental 100-row micro-batch ingestion with cursor state tracking
    ingest_task = PythonOperator(task_id="ingest_bronze_microbatch", python_callable=task_ingest_bronze)
    # 2. Silver: Text cleaning, deduplication, and quality validation
    clean_task = PythonOperator(task_id="clean_silver_layer", python_callable=task_clean_silver)
    # 3. AI Scoring: Multilingual sentiment & issue categorization via XLM-RoBERTa
    sentiment_task = PythonOperator(task_id="ai_sentiment_scoring", python_callable=task_ai_sentiment)
    # 4. Gold: Dimensional modeling into Star Schema v3.1 tables
    warehouse_task = PythonOperator(task_id="transform_star_schema", python_callable=task_transform_warehouse)
    # 5. Cloud Load: Incremental upsert/append to Azure SQL Database
    load_cloud_task = PythonOperator(task_id="load_to_azure_sql", python_callable=task_load_azure_sql)
    # 6. Telemetry: Post-run stage metrics update
    telemetry_task = PythonOperator(task_id="update_monitoring_telemetry", python_callable=task_update_telemetry)

    ingest_task >> clean_task >> sentiment_task >> warehouse_task >> load_cloud_task >> telemetry_task
```

* **Memory-Safe Ingestion:** Instead of loading multi-gigabyte raw files into RAM, `ingestion.py` tracks the last processed offset in `data/state/ingestion_state.json` and streams product metadata in `100`-row micro-batches.
* **AI Sentiment & Root-Cause Tagging:** Uses `cardiffnlp/twitter-xlm-roberta-base-sentiment` (pre-cached inside Docker) to classify reviews into `POSITIVE`, `NEGATIVE`, or `NEUTRAL`, calculate confidence scores, and extract business issue tags (`Sizing & Fit`, `Material & Quality`, `Price & Value`, `Shipping & Delivery`).

### B. Observability & Performance Pipeline (`pipeline_performance_monitoring`)
Defined in `airflow/dags/pipeline_monitoring_dag.py`, this parallel DAG audits pipeline health every 5 minutes using a **fan-in pattern**:

```python
with DAG(
    dag_id="pipeline_performance_monitoring",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["data-engineering", "observability", "monitoring", "azure-sql"],
) as dag:
    m1_telemetry = PythonOperator(task_id="collect_stage_telemetry", python_callable=task_m1_telemetry)
    m2_errors = PythonOperator(task_id="analyze_data_quality_errors", python_callable=task_m2_errors)
    m3_throughput = PythonOperator(task_id="build_hourly_throughput", python_callable=task_m3_throughput)
    m4_upload_cloud = PythonOperator(task_id="upload_monitoring_to_azure_sql", python_callable=task_m4_upload_cloud)

    [m1_telemetry, m2_errors, m3_throughput] >> m4_upload_cloud
```

---

## 3. Cloud Data Warehouse (Azure SQL — Star Schema v3.1)

| Layer | Table / View Name | Role & Scale |
| :--- | :--- | :--- |
| **Fact Table** | `Fact_Customer_Feedback` | Stores **77,730+** AI-scored reviews, sentiment scores, ratings, and issue types. |
| **Dimension** | `Dim_Product` | Product master catalog (**2,240+** unique products and categories). |
| **Dimension** | `Dim_Date` | Calendar hierarchy (`year`, `quarter`, `month`, `day`) for time-series slicing. |
| **Analytical Views** | `vw_Summary_By_Product`<br>`vw_Summary_By_Date`<br>`vw_Summary_By_Issue` | Pre-aggregated SQL views consumed directly by Power BI visuals. |
| **Observability** | `Fact_Pipeline_Runs`<br>`Fact_Pipeline_Errors`<br>`Fact_Pipeline_Throughput_Hourly` | Tracks stage execution duration, rejected records audit, and hourly ingestion throughput. |

---

## 4. Repository Structure

```text
AI-Customer-Feedback-Pipeline/
├── airflow/
│   └── dags/
│       ├── customer_feedback_dag.py       # Main 6-stage ETL + AI + Warehouse DAG
│       └── pipeline_monitoring_dag.py     # Parallel 4-stage Observability DAG
├── config/
│   └── config.yaml                        # Centralized batch sizes, file paths & DB settings
├── data/
│   └── state/
│       └── ingestion_state.json           # Persistent micro-batch cursor position
├── sql/
│   ├── warehouse_schema.sql               # Star Schema v3.1 DDL (Tables & Indexes)
│   └── aggregations.sql                   # Analytical views for Power BI
├── src/
│   ├── ai/sentiment_analysis.py           # Hugging Face inference & issue extraction
│   ├── database/connection.py             # Azure SQL connection, Auto-Pause retry & loader
│   ├── ingestion/ingestion.py             # Streaming Bronze micro-batch reader
│   ├── monitoring/pipeline_monitor.py     # Stage telemetry, error audit & throughput
│   ├── preprocessing/cleaning.py          # Silver layer validation & deduplication
│   └── transformations/warehouse_transformer.py # Dimensional modeling (Star Schema v3.1)
├── docker-compose.yml                     # Airflow Webserver, Scheduler & Init containers
├── Dockerfile                             # Custom Airflow image (ML + ODBC Driver 18)
├── requirements.txt                       # Pinned compatible dependencies (Pandas 2.1.4)
└── .env.example                           # Environment variables template
```

---

## 5. Quickstart & Operations

### 1. Configure Environment Variables
Copy `.env.example` to `.env` and set your Azure SQL credentials:
```bash
cp .env.example .env
```

### 2. Build & Start Docker Containers
```powershell
docker compose up -d --build
```

### 3. Pre-Cache the AI Model (One-Time Setup)
Download the XLM-RoBERTa weights (`1.11 GB`) into the container cache to prevent task timeouts:
```powershell
docker compose exec -e HF_HUB_DISABLE_XET=1 airflow-scheduler python -c "from transformers import AutoTokenizer, AutoModelForSequenceClassification; m='cardiffnlp/twitter-xlm-roberta-base-sentiment'; AutoTokenizer.from_pretrained(m); AutoModelForSequenceClassification.from_pretrained(m); print('Model Cached!')"
```

### 4. Activate Automated Pipelines
```powershell
docker compose exec airflow-scheduler airflow dags unpause customer_feedback_ai_pipeline
docker compose exec airflow-scheduler airflow dags unpause pipeline_performance_monitoring
```
Open **`http://localhost:8080`** to monitor live runs and refresh **Power BI** to view updated cloud metrics.

### 5. Safe Shutdown (Preserves Model Cache & Saves Azure Credits)
```powershell
docker compose exec airflow-scheduler airflow dags pause customer_feedback_ai_pipeline
docker compose exec airflow-scheduler airflow dags pause pipeline_performance_monitoring
docker compose stop
```