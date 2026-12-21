# AI-Enhanced Customer Feedback Data Pipeline (Fashion Domain)

> **Status note (Dec 2026):** the README and the code are the source of truth. Sections 8.2 and 8.3 are historical hand-over notes: the Azure SQL warehouse and the Docker/Airflow stack described there as pending are now in place (see README). The loader performs a `MERGE` upsert on `review_id` (it updates existing rows, not insert-only), and `python -m src.database.connection` deploys the schema, monitoring tables and views and then loads the warehouse CSVs (use `--init-only` to skip the load).

> **Project:** `AI-Customer-Feedback-Pipeline`  
> **Workspace:** `E:\AI-Customer-Feedback-Pipeline` (Windows 11, PowerShell, `.venv`)  
> **Schema version:** Final Data Schema Contract v3 / v3.1  
> **Languages supported:** English (`en`) and Arabic (`ar`)  
> **Architecture:** Medallion (Raw → Bronze → Silver → Gold Star Schema) → Azure SQL Database → Power BI, orchestrated by Apache Airflow (Docker), with bulk GPU inference on Google Colab (T4)

---

## Table of Contents

1. [Executive Summary & Problem Statement](#1-executive-summary--problem-statement)
2. [System Architecture & Medallion Flow](#2-system-architecture--medallion-flow)
3. [Class & Schema Architecture Diagram](#3-class--schema-architecture-diagram)
4. [Data Schema Contract (Final v3 / v3.1)](#4-data-schema-contract-final-v3--v31)
5. [Raw Datasets & Exact Pipeline Metrics](#5-raw-datasets--exact-pipeline-metrics)
6. [Code Walkthrough & Key Engineering Solutions](#6-code-walkthrough--key-engineering-solutions)
7. [Orchestration & Execution (CLI & Apache Airflow)](#7-orchestration--execution-cli--apache-airflow)
8. [Project Directory Structure, Cloud Deployment Status & Roadmap](#8-project-directory-structure-cloud-deployment-status--roadmap)
9. [Appendix: Configuration, Environment Variables & Implementation Notes](#9-appendix-configuration-environment-variables--implementation-notes)

> **Grounding note.** This document is derived exclusively from the project handover, the schema/DDL files, `config/config.yaml`, and the source code supplied for `main.py`, the two Airflow DAGs, `ingestion.py`, `sentiment_analysis.py`, `warehouse_transformer.py`, `connection.py`, `pipeline_monitor.py`, and `logger.py`. The source code of `src/preprocessing/cleaning.py`, `src/transformations/aggregations.py`, the test files, and the Google Colab notebook was **not** supplied; those components are described only by the role stated in the handover and by how other modules consume their outputs.

---

## 1. Executive Summary & Problem Statement

### 1.1 Business Problem

E-commerce fashion reviews arrive from many unrelated sources (scraped Amazon data, Kaggle datasets, a synthetic generated dataset, a brand's own review export, and a retail catalog file). Each source has its own column names, rating scales, date formats, and languages. In this raw form the data cannot answer business questions such as:

- Which products and product categories attract the most negative feedback?
- What are customers complaining about (sizing, material, shipping, colour, price)?
- How does the customer-supplied star rating compare with the sentiment the text actually expresses?
- How does feedback differ between English and Arabic reviewers?

The project turns this heterogeneous, multilingual raw data into a governed, analytics-ready **star schema** enriched with AI-generated sentiment, a confidence score, an AI-derived 1–5 rating, and a rule-based issue category, then publishes it to a cloud warehouse for Power BI.

### 1.2 Objectives

| # | Objective | Realised by |
|---|-----------|-------------|
| 1 | Ingest 10 heterogeneous raw CSV files into one unified Bronze schema | `src/ingestion/ingestion.py` |
| 2 | Clean text in place (HTML/URL stripping) while preserving emojis, casing and punctuation, and detect language | `src/preprocessing/cleaning.py` |
| 3 | Score sentiment, confidence, `ai_rating` (1–5) and `issue_type` for English and Arabic text | `src/ai/sentiment_analysis.py` (`cardiffnlp/twitter-xlm-roberta-base-sentiment`) |
| 4 | Model the result as a star schema | `src/transformations/warehouse_transformer.py`, `sql/warehouse_schema.sql` |
| 5 | Load idempotently into Azure SQL Database | `src/database/connection.py` |
| 6 | Expose analytical views for BI | `sql/aggregations.sql` |
| 7 | Make the pipeline observable (stage runtimes, rejected rows, throughput) | `src/monitoring/pipeline_monitor.py`, `sql/monitoring_schema.sql` |
| 8 | Automate incremental runs | Apache Airflow DAGs (Docker) |

### 1.3 Scope

| In scope | Status |
|----------|--------|
| Raw → Bronze → Silver → Gold → Star Schema pipeline (code) | Implemented |
| Bulk AI inference of a 200,000-row stratified sample on Google Colab (T4 GPU) | Completed (~5 minutes) |
| Azure resource group and SQL logical server | Created |
| Azure SQL database `CustomerFeedbackDW` | **Pending** (initial creation failed with `Conflict`) |
| Power BI dashboard (`powerbi/dashboard.pbix`) | **Pending** |
| `Dockerfile` / `docker-compose.yaml` for Airflow | **Pending** (DAGs are written) |

### 1.4 Bilingual Support

The pipeline is bilingual end to end:

- **Data:** the full Silver layer holds `3,079,260` rows — `3,054,752` English (`en`) and `24,508` Arabic (`ar`). The 200,000-row stratified sample keeps **all 24,508 Arabic rows**.
- **Model:** `cardiffnlp/twitter-xlm-roberta-base-sentiment` is a multilingual XLM-RoBERTa model, used for both languages.
- **Issue classification:** every issue-category regular expression in `sentiment_analysis.py` contains both English keywords and Arabic keywords.
- **Warehouse:** `Fact_Customer_Feedback.language` (`VARCHAR(10)`, default `'en'`) is indexed (`IX_Fact_Language`) and exposed in `vw_Summary_By_Issue`.

### 1.5 Expected Deliverables

| Deliverable | Location |
|-------------|----------|
| Layered datasets | `data/bronze/`, `data/silver/`, `data/gold/` |
| Star Schema CSVs | `data/gold/warehouse_tables/` |
| Cloud warehouse DDL, views, monitoring DDL | `sql/warehouse_schema.sql`, `sql/aggregations.sql`, `sql/monitoring_schema.sql` |
| Schema contract | `docs/schema_contract_v3.md` |
| CLI entrypoint | `main.py` |
| Airflow DAGs | `airflow/dags/` |
| BI dashboard | `powerbi/dashboard.pbix` (pending) |
| This documentation | `docs/project_documentation.md` / `README.md` |

---

## 2. System Architecture & Medallion Flow

### 2.1 End-to-End Flow

```mermaid
flowchart LR
    subgraph RAW["Raw"]
        R1["10 CSV files in data/raw/<br/>9 review files + 1 product catalog"]
    end

    subgraph BRONZE["Bronze"]
        B1["ingestion.py<br/>adaptive schema mapping<br/>catalog enrichment<br/>validation"]
        B2[("bronze_reviews.csv<br/>3,710,695 rows")]
        BF[("failed_ingestion.csv<br/>167,451 rows")]
    end

    subgraph SILVER["Silver"]
        S1["cleaning.py<br/>in-place HTML/URL strip<br/>language detection"]
        S2[("silver_reviews_full.csv<br/>3,079,260 rows")]
        S3[("silver_reviews.csv<br/>200,000 stratified sample")]
        SF[("failed_cleaning.csv<br/>631,435 rows")]
    end

    subgraph GOLD["Gold"]
        G1["Google Colab T4 GPU<br/>bulk inference"]
        G1b["sentiment_analysis.py<br/>local / Airflow incremental"]
        G2[("gold_reviews.csv<br/>200,000 rows")]
        G3["warehouse_transformer.py"]
        G4[("dim_product 97,578<br/>dim_date 4,048<br/>fact_customer_feedback 200,000")]
    end

    subgraph CLOUD["Cloud and BI"]
        C1["connection.py<br/>resilient incremental loader"]
        C2[("Azure SQL Database<br/>CustomerFeedbackDW")]
        C3["Views: vw_Summary_By_*"]
        C4["Power BI dashboard"]
    end

    subgraph OBS["Observability"]
        M1["pipeline_monitor.py"]
        M2[("Fact_Pipeline_Runs<br/>Fact_Pipeline_Errors<br/>Fact_Pipeline_Throughput_Hourly")]
    end

    AF["Apache Airflow in Docker<br/>2 DAGs, every 5 minutes"]

    R1 --> B1 --> B2
    B1 --> BF
    B2 --> S1 --> S2
    S1 --> SF
    S2 -. "balanced stratified sampling" .-> S3
    S3 --> G1 --> G2
    S3 --> G1b --> G2
    G2 --> G3 --> G4 --> C1 --> C2 --> C3 --> C4
    BF --> M1
    SF --> M1
    G2 --> M1
    M1 --> M2
    M2 --> C2
    AF -. "orchestrates" .-> B1
    AF -. "orchestrates" .-> M1
```

### 2.2 Layer Responsibilities

| Layer | Artifact | Producer | Purpose |
|-------|----------|----------|---------|
| **Raw** | 10 CSV files in `data/raw/` | External sources | Untouched source data, heterogeneous schemas |
| **Bronze** | `data/bronze/bronze_reviews.csv` | `src/ingestion/ingestion.py` | Unified column names, generated IDs, converted dates, catalog-enriched product names, validated rows; rejects go to `data/failed/failed_ingestion.csv` |
| **Silver** | `data/silver/silver_reviews_full.csv`, `data/silver/silver_reviews.csv` | `src/preprocessing/cleaning.py` | In-place text cleaning (HTML/URL removal; emojis, casing and punctuation preserved), language detection; rejects go to `data/failed/failed_cleaning.csv` |
| **Gold** | `data/gold/gold_reviews.csv` | `src/ai/sentiment_analysis.py` (and the Colab run) | Adds `sentiment`, `confidence`, `ai_rating` (1–5), `issue_type`, `_processed_at` |
| **Gold Star Schema** | `data/gold/warehouse_tables/*.csv` | `src/transformations/warehouse_transformer.py` | `Dim_Product`, `Dim_Date`, `Fact_Customer_Feedback` |
| **Warehouse** | Azure SQL Database `CustomerFeedbackDW` | `src/database/connection.py` | Persistent star schema, analytical views |
| **BI** | Power BI Desktop | Analyst | Executive dashboard |
| **Observability** | `Fact_Pipeline_*` tables | `src/monitoring/pipeline_monitor.py` | Runtimes, rejected-row analysis, hourly throughput |

### 2.3 Where Each Workload Runs

| Workload | Where | Why |
|----------|-------|-----|
| Ingestion, cleaning, warehouse transformation, loading, monitoring | Local machine / Airflow container | CPU-bound, chunked, memory-conscious |
| Bulk transformer inference (200,000 rows) | **Google Colab, T4 GPU** — `BATCH_SIZE=256`, `MAX_LENGTH=128`, FP16 autocast, ~5 minutes | Avoids slow CPU inference at scale |
| Incremental inference of new micro-batch rows | `run_sentiment_analysis()` — uses CUDA if available, otherwise CPU; `config.yaml` sets `batch_size: 64`, `max_length: 128` | Keeps the Airflow path small and incremental |
| Warehouse | Azure SQL Database (Serverless, with auto-pause) | Managed, low-cost cloud store |
| Orchestration | Apache Airflow (Docker) | Scheduling and dependency control |

### 2.4 Technology Stack

| Area | Technology |
|------|------------|
| Data processing | Python, `pandas`, `numpy`, `PyYAML` |
| Database access | `SQLAlchemy`, `pyodbc`, `python-dotenv` (ODBC Driver 18 for SQL Server) |
| AI | Hugging Face Transformers, PyTorch, `cardiffnlp/twitter-xlm-roberta-base-sentiment` |
| Bulk compute | Google Colab (T4 GPU) |
| Warehouse | Azure SQL Database |
| BI | Power BI Desktop |
| Orchestration | Apache Airflow (Docker) |

---

## 3. Class & Schema Architecture Diagram

### 3.1 Mermaid `classDiagram`

The diagram combines (a) the relational entities of the warehouse, the analytical views and the observability tables, and (b) the pipeline modules, functions and Airflow DAG tasks. Column types are shown without length for diagram compatibility; exact lengths, defaults and constraints are in [Section 4](#4-data-schema-contract-final-v3--v31).

```mermaid
classDiagram
    direction LR

    %% ===================== STAR SCHEMA =====================
    class Dim_Product {
        <<Dimension>>
        INT product_key PK
        VARCHAR product_id UK
        NVARCHAR product_name
        NVARCHAR category
    }

    class Dim_Date {
        <<Dimension>>
        INT date_key PK
        DATE full_date UK
        INT year_num
        INT quarter_num
        INT month_num
        VARCHAR month_name
    }

    class Fact_Customer_Feedback {
        <<Fact>>
        INT feedback_key PK
        VARCHAR review_id UK
        INT product_key FK
        INT date_key FK
        BIT has_original_date
        NVARCHAR review_title
        VARCHAR language
        INT rating
        INT ai_rating
        VARCHAR sentiment
        DECIMAL confidence
        NVARCHAR issue_type
        VARCHAR source
        DATETIME2 _processed_at
    }

    %% ===================== ANALYTICAL VIEWS =====================
    class vw_Summary_By_Product {
        <<View>>
        product_id
        product_name
        category
        sentiment
        total_reviews
        avg_customer_rating
        avg_ai_rating
        avg_confidence
    }

    class vw_Summary_By_Date {
        <<View>>
        full_date
        year_num
        quarter_num
        month_num
        month_name
        has_original_date
        sentiment
        total_reviews
        avg_customer_rating
        avg_ai_rating
    }

    class vw_Summary_By_Issue {
        <<View>>
        issue_type
        sentiment
        language
        source
        total_reviews
        avg_ai_rating
        avg_confidence
    }

    %% ===================== OBSERVABILITY SCHEMA =====================
    class Fact_Pipeline_Runs {
        <<Observability>>
        INT run_metric_key PK
        VARCHAR run_id UQ_run_stage
        INT stage_order
        VARCHAR stage_name UQ_run_stage
        DATETIME2 started_at
        DATETIME2 ended_at
        DECIMAL duration_seconds
        BIGINT records_in
        BIGINT records_out
        BIGINT records_dropped
        VARCHAR status
        VARCHAR run_day_of_week
        INT run_hour
    }

    class Fact_Pipeline_Errors {
        <<Observability>>
        INT error_key PK
        DATE snapshot_date UQ_error
        VARCHAR stage_name UQ_error
        VARCHAR error_category
        VARCHAR raw_failure_code UQ_error
        BIGINT error_count
        VARCHAR day_of_week UQ_error
        INT hour_of_day UQ_error
    }

    class Fact_Pipeline_Throughput_Hourly {
        <<Observability>>
        INT throughput_key PK
        DATE activity_date UQ_tp
        VARCHAR day_of_week
        INT hour_of_day UQ_tp
        VARCHAR layer_name UQ_tp
        BIGINT records_processed
    }

    %% ===================== PIPELINE MODULES =====================
    class MainCLI {
        <<main.py>>
        +main()
        --skip-ai
        --skip-db
        --limit N
    }

    class IngestionModule {
        <<src/ingestion/ingestion.py>>
        ALLOWED_SOURCES
        PRODUCT_ID_ALIASES
        REVIEW_TEXT_ALIASES
        +load_config(config_path) dict
        +is_valid_product_name(pn, rt, rx) bool
        +build_rename_map(columns, is_catalog_file) dict
        +standardize_columns(df, is_catalog_file) DataFrame
        +infer_source(filename, default_source) str
        +make_hash_product_id(name) str
        -_load_state(state_path) dict
        -_save_state(state_path, state) None
        -_read_micro_batch(review_files, batch_size, state_path, loop_demo) list
        -_lookup_catalog_names(catalog_files, needed_pids) dict
        +run_ingestion(input_dir, config_path, batch_size) dict
    }

    class CleaningModule {
        <<src/preprocessing/cleaning.py>>
        +run_cleaning()
    }

    class SentimentModule {
        <<src/ai/sentiment_analysis.py>>
        ISSUE_PATTERNS
        +load_config(config_path) dict
        +classify_issue_type(text, sentiment) str
        +predict_batch(texts, tokenizer, model, device, max_length) list
        +run_sentiment_analysis(limit, config_path) DataFrame
    }

    class WarehouseTransformer {
        <<src/transformations/warehouse_transformer.py>>
        +truncate_utf16(val, max_bytes) str
        +load_config(config_path) dict
        +build_dim_product(df) DataFrame
        +build_dim_date(df) DataFrame
        +run_warehouse_transformation(config_path) dict
    }

    class DatabaseConnection {
        <<src/database/connection.py>>
        TRANSIENT_SQL_CODES
        +truncate_utf16(val, max_bytes) str
        +load_config(config_path) dict
        +get_sql_engine() Engine
        +wait_for_azure_db(engine) None
        +execute_sql_script(engine, script_path) None
        +load_warehouse_to_sql(config_path) None
    }

    class PipelineMonitor {
        <<src/monitoring/pipeline_monitor.py>>
        ERROR_LABELS
        +load_config(config_path) dict
        +record_stage_telemetry(run_id, stage_order, stage_name, started_at, ended_at, records_in, records_out, status, log_dir) None
        +parse_historical_logs(log_path) list
        +collect_stage_telemetry(config_path) DataFrame
        +analyze_data_quality_errors(config_path) DataFrame
        +build_hourly_throughput(config_path) DataFrame
        +upload_monitoring_to_azure_sql(config_path) None
    }

    class Logger {
        <<src/utils/logger.py>>
        +get_logger(name, log_dir) Logger
    }

    %% ===================== AIRFLOW =====================
    class DAG_customer_feedback_ai_pipeline {
        <<Airflow DAG every 5 min>>
        +task_ingest_bronze()
        +task_clean_silver()
        +task_ai_sentiment()
        +task_transform_warehouse()
        +task_load_azure_sql()
        +task_update_telemetry()
    }

    class DAG_pipeline_performance_monitoring {
        <<Airflow DAG every 5 min>>
        +task_m1_telemetry()
        +task_m2_errors()
        +task_m3_throughput()
        +task_m4_upload_cloud()
    }

    %% ===================== RELATIONAL RELATIONSHIPS =====================
    Dim_Product "1" --> "0..*" Fact_Customer_Feedback : product_key
    Dim_Date "1" --> "0..*" Fact_Customer_Feedback : date_key

    Fact_Customer_Feedback <.. vw_Summary_By_Product : aggregates
    Dim_Product <.. vw_Summary_By_Product : joins
    Fact_Customer_Feedback <.. vw_Summary_By_Date : aggregates
    Dim_Date <.. vw_Summary_By_Date : joins
    Fact_Customer_Feedback <.. vw_Summary_By_Issue : aggregates

    %% ===================== MODULE DEPENDENCIES =====================
    MainCLI ..> IngestionModule : run_ingestion
    MainCLI ..> CleaningModule : run_cleaning
    MainCLI ..> SentimentModule : run_sentiment_analysis
    MainCLI ..> WarehouseTransformer : run_warehouse_transformation
    MainCLI ..> DatabaseConnection : load_warehouse_to_sql
    MainCLI ..> PipelineMonitor : record_stage_telemetry
    MainCLI ..> Logger : get_logger

    DAG_customer_feedback_ai_pipeline ..> IngestionModule
    DAG_customer_feedback_ai_pipeline ..> CleaningModule
    DAG_customer_feedback_ai_pipeline ..> SentimentModule
    DAG_customer_feedback_ai_pipeline ..> WarehouseTransformer
    DAG_customer_feedback_ai_pipeline ..> DatabaseConnection
    DAG_customer_feedback_ai_pipeline ..> PipelineMonitor
    DAG_pipeline_performance_monitoring ..> PipelineMonitor

    SentimentModule ..> Logger
    WarehouseTransformer ..> Logger
    DatabaseConnection ..> Logger
    PipelineMonitor ..> Logger
    PipelineMonitor ..> DatabaseConnection : get_sql_engine, wait_for_azure_db, execute_sql_script

    %% ===================== MODULE TO TABLE DEPENDENCIES =====================
    WarehouseTransformer ..> Dim_Product : builds dim_product.csv
    WarehouseTransformer ..> Dim_Date : builds dim_date.csv
    WarehouseTransformer ..> Fact_Customer_Feedback : builds fact_customer_feedback.csv
    DatabaseConnection ..> Dim_Product : incremental insert
    DatabaseConnection ..> Dim_Date : incremental insert
    DatabaseConnection ..> Fact_Customer_Feedback : incremental insert
    DatabaseConnection ..> vw_Summary_By_Product : refreshes
    DatabaseConnection ..> vw_Summary_By_Date : refreshes
    DatabaseConnection ..> vw_Summary_By_Issue : refreshes
    PipelineMonitor ..> Fact_Pipeline_Runs : insert new stage runs
    PipelineMonitor ..> Fact_Pipeline_Errors : refresh snapshot
    PipelineMonitor ..> Fact_Pipeline_Throughput_Hourly : truncate and reload
```

### 3.2 Entity Explanations

#### Star schema

| Entity | Type | Grain / purpose |
|--------|------|-----------------|
| `Dim_Product` | Dimension | One row per distinct `product_id`. Surrogate key `product_key` (IDENTITY). Holds `product_name` and `category` (always `Fashion` per `schema_defaults.category`). |
| `Dim_Date` | Dimension | One row per distinct calendar date found in the data. `date_key` is a smart key in `YYYYMMDD` integer form, with year, quarter, month number and month name. |
| `Fact_Customer_Feedback` | Fact | One row per review (`review_id` is unique). Carries the original customer `rating` (nullable), the AI-derived `ai_rating`, `sentiment`, `confidence`, `issue_type`, `language`, `source`, and lineage timestamp `_processed_at`. `has_original_date` flags whether the review carried a real date. |

#### Analytical views

| View | Grain | Source tables |
|------|-------|---------------|
| `vw_Summary_By_Product` | product × sentiment | `Fact_Customer_Feedback` ⨝ `Dim_Product` |
| `vw_Summary_By_Date` | date × `has_original_date` × sentiment | `Fact_Customer_Feedback` ⨝ `Dim_Date` |
| `vw_Summary_By_Issue` | `issue_type` × sentiment × language × source | `Fact_Customer_Feedback` |

#### Observability tables

| Entity | Grain / purpose |
|--------|-----------------|
| `Fact_Pipeline_Runs` | One row per (`run_id`, `stage_name`): start/end time, duration, records in/out/dropped, status, weekday and hour of the run. |
| `Fact_Pipeline_Errors` | One row per (snapshot date, stage, raw failure code, weekday, hour): rejected-record counts, grouped into a business-readable `error_category`. |
| `Fact_Pipeline_Throughput_Hourly` | One row per (activity date, hour, layer): number of records stamped in that hour at the Bronze, Silver or Gold layer — a time-series / heatmap source. |

### 3.3 Relationships and Cardinality

| Relationship | Cardinality | Enforcement |
|--------------|-------------|-------------|
| `Dim_Product` → `Fact_Customer_Feedback` via `product_key` | 1 : 0..* | `CONSTRAINT FK_Fact_Product`, `product_key INT NOT NULL`, index `IX_Fact_ProductKey` |
| `Dim_Date` → `Fact_Customer_Feedback` via `date_key` | 1 : 0..* | `CONSTRAINT FK_Fact_Date`, `date_key INT NOT NULL`, index `IX_Fact_DateKey` |
| Views → tables | dependency (read-only) | `CREATE OR ALTER VIEW` with `JOIN` / `GROUP BY` |
| `Fact_Pipeline_Runs`, `Fact_Pipeline_Errors`, `Fact_Pipeline_Throughput_Hourly` ↔ star schema | **none** (no declared foreign keys) | They are stand-alone observability fact tables. Within `Fact_Pipeline_Runs`, rows of one execution are grouped logically by `run_id`; uniqueness is `UQ_Pipeline_Run_Stage (run_id, stage_name)`. |

### 3.4 Module Responsibility Map

| Module | Responsibility |
|--------|----------------|
| `main.py` | CLI entrypoint; runs the five stages sequentially and records telemetry per stage |
| `src/ingestion/ingestion.py` | Raw → Bronze |
| `src/preprocessing/cleaning.py` | Bronze → Silver (source not included in the handover material) |
| `src/ai/sentiment_analysis.py` | Silver → Gold (sentiment, confidence, `ai_rating`, `issue_type`) |
| `src/transformations/warehouse_transformer.py` | Gold → Star Schema CSVs |
| `src/transformations/aggregations.py` | Analytical aggregations module (source not included) |
| `src/database/connection.py` | Azure SQL / SQL Server engine, retry, DDL execution, incremental loading, view refresh |
| `src/monitoring/pipeline_monitor.py` | Stage telemetry, rejected-record analysis, hourly throughput, upload to Azure SQL |
| `src/utils/logger.py` | Console + file logger writing `logs/pipeline.log` |

---

## 4. Data Schema Contract (Final v3 / v3.1)

### 4.1 Schema Evolution Summary (v2 → v3 → v3.1)

| Change | Reason |
|--------|--------|
| Removed redundant `cleaned_text`; `review_text` is now cleaned **in place** | One authoritative text column |
| Cleaning preserves emojis, casing and punctuation (`!`, `?`) | Stronger sentiment signal for the transformer |
| Dropped sparse `customer_id` | Mostly empty across sources |
| Rows with missing or `Unknown` `product_name` are rejected | Dimension integrity |
| Added `ai_rating` (1–5) = `round(1·P(NEG) + 3·P(NEU) + 5·P(POS))` | Comparable scale versus customer star rating |
| v3.1: added `has_original_date` and `review_title` to the DDL | Distinguish real dates from defaulted ones; keep review headline |

### 4.2 Layer 1 — Raw → Bronze: `data/bronze/bronze_reviews.csv`

Column list is taken from `bronze_cols` in `run_ingestion()`. Rejected rows are written to `data/failed/failed_ingestion.csv` with the same columns plus `failure_reason`.

| # | Column | Type / format | Nullable | Notes |
|---|--------|---------------|----------|-------|
| 1 | `review_id` | string | No | From source alias (`review_id`, `id`, `reviewer_id`, `feedback_id`) or generated as `REV_F{file_idx}_{i:07d}` |
| 2 | `product_id` | string | No | From alias (`product_id`, `asin`, `item_id`, `parent_asin`, `sku`, `id`) or, when only a name exists, `PROD_` + first 10 hex chars (uppercase) of the MD5 of the lower-cased name |
| 3 | `product_name` | string, ≥ 2 chars | No | From alias, else catalog lookup by `product_id`, else `Product_<product_id>` |
| 4 | `category` | string | No | Constant from `schema_defaults.category` = `Fashion` |
| 5 | `review_title` | string | Yes | Aliases: `review_title`, `title`, `summary`, `headline`, `review_headline`; text before the first `\|\|\|` only |
| 6 | `review_text` | string | No | Aliases: `review_text`, `text`, `review`, `body`, `comment`, `content`, `reviews`; length ≥ `min_text_length` |
| 7 | `rating` | `Int64` | Yes | Integer 1–5 only (aliases: `rating`, `stars`, `score`, `overall`, `star_rating`) |
| 8 | `source` | string | No | One of `Amazon_Scraped`, `Synthetic_Generated`, `API`, `Kaggle`, `Manual_Upload`, or the configured `default_source` (`Kaggle_Real`) |
| 9 | `_ingested_at` | UTC timestamp `%Y-%m-%dT%H:%M:%SZ` | No | Set once per ingestion run |
| 10 | `review_date` | `YYYY-MM-DD` when converted from Unix time; otherwise as supplied | Yes | Aliases: `review_date`, `date`, `timestamp`, `time`, `created_at`, `reviewtime`; values `> 1e11` treated as milliseconds, `> 1e8` and `≤ 1e11` as seconds |
| 11 | `language` | string | Yes | Aliases: `language`, `lang`, `locale` |

**Bronze rejection codes** (`failure_reason`, concatenated with `"; "`):

| Code | Condition |
|------|-----------|
| `invalid_source` | `source` not in the allowed set |
| `missing_review_id` | empty `review_id` |
| `duplicate_review_id` | repeated `review_id` within the processed chunk |
| `missing_product_id` | empty `product_id` |
| `missing_or_invalid_product_name` | `product_name` shorter than 2 characters |
| `text_length_lt_{N}` | `review_text` shorter than `min_text_length` (`N = 3` with the shipped `config.yaml`) |
| `invalid_rating_range` | non-numeric, outside 1–5, or non-integer rating |

### 4.3 Layer 2 — Bronze → Silver

| File | Rows | Purpose |
|------|------|---------|
| `data/silver/silver_reviews_full.csv` | `3,079,260` (`en` 3,054,752 · `ar` 24,508) | Full cleaned backup used for incremental runs |
| `data/silver/silver_reviews.csv` | `200,000` | Balanced stratified sample (includes all 24,508 Arabic rows); input of AI inference |
| `data/failed/failed_cleaning.csv` | `631,435` | Rows rejected by cleaning, with `failure_reason` |

`cleaning.py` performs in-place HTML/URL stripping (preserving emojis and casing) and language detection (handover). The exact Silver column order lives in `docs/schema_contract_v3.md`, which was not part of the supplied material. What the supplied code confirms about Silver:

- It keeps the Bronze business columns used downstream (`review_id`, `product_id`, `product_name`, `category`, `review_title`, `review_text`, `rating`, `source`, `review_date`, `language`).
- It carries a `_cleaned_at` timestamp (read by `build_hourly_throughput()` from `silver_reviews.csv`).
- `has_original_date` is consumed by the warehouse transformer (defaults to `1` if absent).
- Rejection codes seen in the monitoring label map and attributable to this stage: `duplicate_review_content`, `unsupported_language`, `text_length_lt_3` (the monitor classifies whatever codes appear in `failed_cleaning.csv`).

### 4.4 Gold (AI-Enriched) Layer: `data/gold/gold_reviews.csv`

Every Silver column plus the five columns written by `run_sentiment_analysis()`:

| Column | Type | Rule |
|--------|------|------|
| `sentiment` | `POSITIVE` / `NEGATIVE` / `NEUTRAL` | Model label normalised by substring (`POS`, `NEG`, otherwise neutral) |
| `confidence` | float, 4 decimals | Maximum softmax probability |
| `ai_rating` | integer 1–5 | `max(1, min(5, round(1·P(NEG) + 3·P(NEU) + 5·P(POS))))` |
| `issue_type` | string | First matching category in `ISSUE_PATTERNS`; else `No Specific Issue` (if positive) or `General Feedback` |
| `_processed_at` | UTC timestamp | Batch processing time |

Failed inferences are written to `data/failed/failed_ai_inference.csv` (only created if any row fails).

### 4.5 Layer 3 — Gold Star Schema

Source: `sql/warehouse_schema.sql` (idempotent: each table is created only if absent).

```sql
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Dim_Product')
BEGIN
    CREATE TABLE Dim_Product (
        product_key INT IDENTITY(1,1) PRIMARY KEY,
        product_id VARCHAR(100) NOT NULL UNIQUE,
        product_name NVARCHAR(255) NOT NULL,
        category NVARCHAR(100) NOT NULL
    );
END;
GO

IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Dim_Date')
BEGIN
    CREATE TABLE Dim_Date (
        date_key INT PRIMARY KEY,
        full_date DATE NOT NULL UNIQUE,
        year_num INT NOT NULL,
        quarter_num INT NOT NULL,
        month_num INT NOT NULL,
        month_name VARCHAR(20) NOT NULL
    );
END;
GO

IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Fact_Customer_Feedback')
BEGIN
    CREATE TABLE Fact_Customer_Feedback (
        feedback_key INT IDENTITY(1,1) PRIMARY KEY,
        review_id VARCHAR(100) NOT NULL UNIQUE,
        product_key INT NOT NULL,
        date_key INT NOT NULL,
        has_original_date BIT NOT NULL DEFAULT 1,
        review_title NVARCHAR(150) NULL,
        language VARCHAR(10) NOT NULL DEFAULT 'en',
        rating INT NULL CHECK (rating IS NULL OR (rating >= 1 AND rating <= 5)),
        ai_rating INT NOT NULL CHECK (ai_rating >= 1 AND ai_rating <= 5),
        sentiment VARCHAR(20) NOT NULL CHECK (sentiment IN ('POSITIVE', 'NEGATIVE', 'NEUTRAL')),
        confidence DECIMAL(5, 4) NOT NULL CHECK (confidence >= 0.00 AND confidence <= 1.00),
        issue_type NVARCHAR(150) NULL,
        source VARCHAR(50) NOT NULL,
        _processed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT FK_Fact_Product FOREIGN KEY (product_key) REFERENCES Dim_Product(product_key),
        CONSTRAINT FK_Fact_Date FOREIGN KEY (date_key) REFERENCES Dim_Date(date_key)
    );

    CREATE INDEX IX_Fact_ProductKey ON Fact_Customer_Feedback(product_key);
    CREATE INDEX IX_Fact_DateKey ON Fact_Customer_Feedback(date_key);
    CREATE INDEX IX_Fact_Sentiment ON Fact_Customer_Feedback(sentiment);
    CREATE INDEX IX_Fact_Language ON Fact_Customer_Feedback(language);
END;
GO
```

#### `Dim_Product` (CSV: `dim_product.csv`, 97,578 rows)

| Column | SQL type | Constraint | Notes |
|--------|----------|------------|-------|
| `product_key` | `INT IDENTITY(1,1)` | **PK** | Surrogate key (the CSV holds a local sequence 1..N; the loader re-maps by `product_id`) |
| `product_id` | `VARCHAR(100)` | `NOT NULL UNIQUE` | Natural / business key |
| `product_name` | `NVARCHAR(255)` | `NOT NULL` | Truncated to 500 UTF-16 bytes (= 250 characters) |
| `category` | `NVARCHAR(100)` | `NOT NULL` | `Fashion` |

#### `Dim_Date` (CSV: `dim_date.csv`, 4,048 rows)

| Column | SQL type | Constraint | Notes |
|--------|----------|------------|-------|
| `date_key` | `INT` | **PK** | `YYYYMMDD` |
| `full_date` | `DATE` | `NOT NULL UNIQUE` | |
| `year_num` | `INT` | `NOT NULL` | |
| `quarter_num` | `INT` | `NOT NULL` | |
| `month_num` | `INT` | `NOT NULL` | |
| `month_name` | `VARCHAR(20)` | `NOT NULL` | e.g. `January` |

#### `Fact_Customer_Feedback` (CSV: `fact_customer_feedback.csv`, 200,000 rows)

| Column | SQL type | Constraint | Notes |
|--------|----------|------------|-------|
| `feedback_key` | `INT IDENTITY(1,1)` | **PK** | Dropped from the CSV before insert so SQL Server assigns it |
| `review_id` | `VARCHAR(100)` | `NOT NULL UNIQUE` | Idempotency key |
| `product_key` | `INT` | **FK** → `Dim_Product.product_key`, `NOT NULL` | |
| `date_key` | `INT` | **FK** → `Dim_Date.date_key`, `NOT NULL` | |
| `has_original_date` | `BIT` | `NOT NULL DEFAULT 1` | v3.1 |
| `review_title` | `NVARCHAR(150)` | `NULL` | v3.1; truncated to 290 bytes (145 characters) |
| `language` | `VARCHAR(10)` | `NOT NULL DEFAULT 'en'` | `en` / `ar` |
| `rating` | `INT` | `NULL`, `CHECK` 1–5 | Customer's original rating |
| `ai_rating` | `INT` | `NOT NULL`, `CHECK` 1–5 | |
| `sentiment` | `VARCHAR(20)` | `NOT NULL`, `CHECK IN ('POSITIVE','NEGATIVE','NEUTRAL')` | |
| `confidence` | `DECIMAL(5,4)` | `NOT NULL`, `CHECK` 0–1 | |
| `issue_type` | `NVARCHAR(150)` | `NULL` | Truncated to 290 bytes (145 characters) |
| `source` | `VARCHAR(50)` | `NOT NULL` | |
| `_processed_at` | `DATETIME2` | `NOT NULL DEFAULT SYSUTCDATETIME()` | |

Indexes: `IX_Fact_ProductKey`, `IX_Fact_DateKey`, `IX_Fact_Sentiment`, `IX_Fact_Language`.

### 4.6 Analytical Views (`sql/aggregations.sql`)

```sql
CREATE OR ALTER VIEW vw_Summary_By_Product AS
SELECT p.product_id, p.product_name, p.category, f.sentiment,
       COUNT(f.feedback_key) AS total_reviews,
       ROUND(AVG(CAST(f.rating AS FLOAT)), 2) AS avg_customer_rating,
       ROUND(AVG(CAST(f.ai_rating AS FLOAT)), 2) AS avg_ai_rating,
       ROUND(AVG(CAST(f.confidence AS FLOAT)), 4) AS avg_confidence
FROM Fact_Customer_Feedback f
JOIN Dim_Product p ON f.product_key = p.product_key
GROUP BY p.product_id, p.product_name, p.category, f.sentiment;
GO

CREATE OR ALTER VIEW vw_Summary_By_Date AS
SELECT d.full_date, d.year_num, d.quarter_num, d.month_num, d.month_name,
       f.has_original_date, f.sentiment,
       COUNT(f.feedback_key) AS total_reviews,
       ROUND(AVG(CAST(f.rating AS FLOAT)), 2) AS avg_customer_rating,
       ROUND(AVG(CAST(f.ai_rating AS FLOAT)), 2) AS avg_ai_rating
FROM Fact_Customer_Feedback f
JOIN Dim_Date d ON f.date_key = d.date_key
GROUP BY d.full_date, d.year_num, d.quarter_num, d.month_num, d.month_name, f.has_original_date, f.sentiment;
GO

CREATE OR ALTER VIEW vw_Summary_By_Issue AS
SELECT f.issue_type, f.sentiment, f.language, f.source,
       COUNT(f.feedback_key) AS total_reviews,
       ROUND(AVG(CAST(f.ai_rating AS FLOAT)), 2) AS avg_ai_rating,
       ROUND(AVG(CAST(f.confidence AS FLOAT)), 4) AS avg_confidence
FROM Fact_Customer_Feedback f
GROUP BY f.issue_type, f.sentiment, f.language, f.source;
GO
```

| View | Measures | Typical BI use |
|------|----------|----------------|
| `vw_Summary_By_Product` | `total_reviews`, `avg_customer_rating`, `avg_ai_rating`, `avg_confidence` | Product ranking, sentiment mix per product |
| `vw_Summary_By_Date` | `total_reviews`, `avg_customer_rating`, `avg_ai_rating` | Trend over time; `has_original_date` lets reports exclude defaulted dates |
| `vw_Summary_By_Issue` | `total_reviews`, `avg_ai_rating`, `avg_confidence` | Complaint categories by language and source |

### 4.7 Observability / Monitoring Schema (`sql/monitoring_schema.sql`)

```sql
-- 1. Pipeline Stage Runs & Execution Time
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Fact_Pipeline_Runs')
BEGIN
    CREATE TABLE Fact_Pipeline_Runs (
        run_metric_key INT IDENTITY(1,1) PRIMARY KEY,
        run_id VARCHAR(100) NOT NULL,
        stage_order INT NOT NULL,
        stage_name VARCHAR(50) NOT NULL,
        started_at DATETIME2 NOT NULL,
        ended_at DATETIME2 NOT NULL,
        duration_seconds DECIMAL(10, 2) NOT NULL,
        records_in BIGINT NOT NULL,
        records_out BIGINT NOT NULL,
        records_dropped BIGINT NOT NULL,
        status VARCHAR(20) NOT NULL,
        run_day_of_week VARCHAR(15) NOT NULL,
        run_hour INT NOT NULL,
        CONSTRAINT UQ_Pipeline_Run_Stage UNIQUE (run_id, stage_name)
    );
    CREATE INDEX IX_PipelineRuns_Stage ON Fact_Pipeline_Runs(stage_name);
    CREATE INDEX IX_PipelineRuns_StartedAt ON Fact_Pipeline_Runs(started_at);
END;
GO
```

*(Tables `Fact_Pipeline_Errors` and `Fact_Pipeline_Throughput_Hourly` follow the same `IF NOT EXISTS` pattern in the same file.)*

| Table | Columns | Unique constraint | Indexes |
|-------|---------|-------------------|---------|
| `Fact_Pipeline_Runs` | `run_metric_key` **PK** (IDENTITY), `run_id` `VARCHAR(100)`, `stage_order` `INT`, `stage_name` `VARCHAR(50)`, `started_at` `DATETIME2`, `ended_at` `DATETIME2`, `duration_seconds` `DECIMAL(10,2)`, `records_in` / `records_out` / `records_dropped` `BIGINT`, `status` `VARCHAR(20)`, `run_day_of_week` `VARCHAR(15)`, `run_hour` `INT` (all `NOT NULL`) | `UQ_Pipeline_Run_Stage (run_id, stage_name)` | `IX_PipelineRuns_Stage`, `IX_PipelineRuns_StartedAt` |
| `Fact_Pipeline_Errors` | `error_key` **PK** (IDENTITY), `snapshot_date` `DATE`, `stage_name` `VARCHAR(50)`, `error_category` `VARCHAR(100)`, `raw_failure_code` `VARCHAR(100)`, `error_count` `BIGINT`, `day_of_week` `VARCHAR(15)`, `hour_of_day` `INT` (all `NOT NULL`) | `UQ_Pipeline_Errors (snapshot_date, stage_name, raw_failure_code, day_of_week, hour_of_day)` | `IX_PipelineErrors_Category` |
| `Fact_Pipeline_Throughput_Hourly` | `throughput_key` **PK** (IDENTITY), `activity_date` `DATE`, `day_of_week` `VARCHAR(15)`, `hour_of_day` `INT`, `layer_name` `VARCHAR(40)`, `records_processed` `BIGINT` (all `NOT NULL`) | `UQ_Pipeline_Throughput (activity_date, hour_of_day, layer_name)` | `IX_Throughput_Date` |

### 4.8 CSV → Warehouse Column Mapping Rules

| Rule | Implemented in |
|------|----------------|
| `date_key` = `review_date` parsed → `%Y%m%d` as integer; unparseable dates yield null | `run_warehouse_transformation()` |
| `ai_rating` clipped to 1–5, default `3`; `confidence` rounded to 4 decimals, default `0.0`; `has_original_date` default `1` | `run_warehouse_transformation()` |
| `language` null → `en`; `issue_type` null → `General Feedback` | `run_warehouse_transformation()` |
| Strings truncated by **UTF-16 bytes** (`product_name` 500, `review_title` 290, `issue_type` 290) | `truncate_utf16()` |
| `product_id` cut to 100 chars, `category` to 100, `language` to 10, `review_id` to 100, `source` to 50 | `load_warehouse_to_sql()` |
| `_processed_at` parsed as UTC then made timezone-naive for `DATETIME2` | `load_warehouse_to_sql()` |

---

## 5. Raw Datasets & Exact Pipeline Metrics

### 5.1 The 10 Raw CSV Files (`data/raw/`)

File names are reproduced exactly as provided (including the space before `.csv` in the first two).

| # | File | Key columns | Role |
|---|------|-------------|------|
| 1 | `Amazon-Reviews-2023-amazon_fashion-grouped .csv` | `asin`, `title`, `text`, `review_count` | Review file |
| 2 | `Amazon-Reviews-2023-amazon_fashion-grouped-100-sub-tagged .csv` | `asin`, `title`, `text`, `review_count`, `combined_reviews`, `summary_reviews`, `tags` | Review file |
| 3 | `REAL_DATA 100K EN (1).csv` | `review_id`, `product_id`, `stars`, `review_body`, `language`, `product_category` | Review file |
| 4 | `Womens Clothing E-Commerce Reviews.csv` | `Unnamed: 0`, `Clothing ID`, `Age`, `Title`, `Review Text`, `Rating`, `Recommended IND`, `Positive Feedback Count`, `Division Name`, `Department Name`, `Class Name` | Review file |
| 5 | `amazon_eg_reviews(scraped).csv` | `review_id`, `product_id`, `review_body`, `stars`, `language`, `product_name`, `product_category` | Review file |
| 6 | `amazon_fashion_original.csv` | `rating`, `title`, `text`, `images`, `asin`, `parent_asin`, `user_id`, `timestamp`, `helpful_vote`, `verified_purchase` | Review file |
| 7 | `data_amazon.xlsx - Sheet1.csv` | `Title`, `Review`, `Cons_rating`, `Cloth_class`, `Materials`, `Construction`, `Color`, `Finishing`, `Durability` | Review file |
| 8 | `fashion_reviews_200000_rows(gen).csv` | `review_id`, `product_id`, `product_name`, `rating`, `review_text`, `review_language`, `review_date`, etc. | Review file (synthetic) |
| 9 | `fashionnova_reviews.csv` | `Reviewer Name`, `Profile Link`, `Country`, `Review Count`, `Review Date`, `Rating`, `Review Title`, `Review Text`, `Date of Experience` | Review file |
| 10 | `myntra202305041052.csv` | `id`, `name`, `img`, `asin`, `price`, `mrp`, `rating`, `ratingTotal`, `discount`, `seller`, `purl` | **Product catalog** (no review text) — enriches `product_id → product_name` |

**Source labelling.** `infer_source(filename, default_source)` lower-cases the file name: names containing `fashion_reviews` or `synthetic` → `Synthetic_Generated`; containing `amazon` → `Amazon_Scraped`; containing `api` → `API`; anything else → the configured default `Kaggle_Real`. A `source` column already present in a file takes precedence (blank values are filled by this rule). This matches the three source strata in the Silver sample (`Amazon_Scraped`, `Kaggle_Real`, `Synthetic_Generated`).

**Review file vs catalog file.** A CSV is treated as a *review file* if any header (lower-cased) matches a review-text alias; otherwise it is a *catalog file*. Of the ten files, nine are review files and one (`myntra202305041052.csv`) is the catalog.

### 5.2 Exact Pipeline Metrics

| Stage | Artifact | Valid rows | Rejected rows |
|-------|----------|-----------:|--------------:|
| Product lookup catalog | built in memory by `_lookup_catalog_names` / catalog file | **876,611** unique `product_id → product_name` mappings | — |
| Raw (9 review files) | `data/raw/` | **3,878,146** | — |
| Bronze | `bronze_reviews.csv` | **3,710,695** | **167,451** (`failed_ingestion.csv`) |
| Silver (full) | `silver_reviews_full.csv` | **3,079,260** | **631,435** (`failed_cleaning.csv`) |
| Silver (stratified sample) | `silver_reviews.csv` | **200,000** | — |
| Gold | `gold_reviews.csv` | **200,000** | `failed_ai_inference.csv` only if any inference fails |
| `Dim_Product` | `dim_product.csv` | **97,578** | — |
| `Dim_Date` | `dim_date.csv` | **4,048** | — |
| `Fact_Customer_Feedback` | `fact_customer_feedback.csv` | **200,000** | — |

**Reconciliation (arithmetic on the figures above):**

- Raw → Bronze: 3,710,695 + 167,451 = **3,878,146** ✔ (rejection ≈ 4.32 %)
- Bronze → Silver: 3,079,260 + 631,435 = **3,710,695** ✔ (rejection ≈ 17.02 %)
- Silver language split: 3,054,752 (`en`) + 24,508 (`ar`) = **3,079,260** ✔

### 5.3 Balanced Stratified Sample (`silver_reviews.csv`, 200,000 rows)

| Source | Language | Rows |
|--------|----------|-----:|
| `Amazon_Scraped` | `ar` | 1,615 |
| `Amazon_Scraped` | `en` | 92,329 |
| `Kaggle_Real` | `en` | 40,923 |
| `Synthetic_Generated` | `ar` | 22,893 |
| `Synthetic_Generated` | `en` | 42,240 |
| **Total** | | **200,000** |

Check: Arabic rows 1,615 + 22,893 = **24,508** — every Arabic row of the full Silver layer is in the sample. English rows 92,329 + 40,923 + 42,240 = 175,492.

### 5.4 Gold Inference Run

| Property | Value |
|----------|-------|
| Model | `cardiffnlp/twitter-xlm-roberta-base-sentiment` |
| Platform | Google Colab, T4 GPU |
| Settings | `BATCH_SIZE=256`, `MAX_LENGTH=128`, FP16 autocast |
| Rows processed | 200,000 |
| Duration | ~5 minutes |

---

## 6. Code Walkthrough & Key Engineering Solutions

### 6.1 Adaptive Two-Pass & Incremental Micro-Batch Ingestion — `src/ingestion/ingestion.py`

`run_ingestion()` works in two passes:

- **Pass 1 — schema discovery.** Read only the *header* (`nrows=0`) of every CSV, and classify each file as a review file or a catalog file.
- **Pass 2 — processing.** Read the review files (full or micro-batch), standardise columns, enrich product names from the catalog, convert dates, validate, and append valid/invalid rows to Bronze / failed CSVs chunk by chunk.

#### 6.1.1 Column-alias mapping (heterogeneous schemas)

```python
PRODUCT_ID_ALIASES = ["product_id", "asin", "item_id", "parent_asin", "sku", "id"]
PRODUCT_NAME_ALIASES = ["product_name", "item_name", "name", "product_title", "product"]
REVIEW_TITLE_ALIASES = ["review_title", "title", "summary", "headline", "review_headline"]
REVIEW_TEXT_ALIASES = ["review_text", "text", "review", "body", "comment", "content", "reviews"]
RATING_ALIASES = ["rating", "stars", "score", "overall", "star_rating"]
LANGUAGE_ALIASES = ["language", "lang", "locale"]
DATE_ALIASES = ["review_date", "date", "timestamp", "time", "created_at", "reviewtime"]
REVIEW_ID_ALIASES = ["review_id", "id", "reviewer_id", "feedback_id"]


def build_rename_map(columns: list[str], is_catalog_file: bool = False) -> dict[str, str]:
    clean_cols = [c.strip() for c in columns]
    lower_to_orig = {c.lower(): c for c in clean_cols}
    rename_map: dict[str, str] = {}

    alias_groups = [
        ("review_text", REVIEW_TEXT_ALIASES),
        ("product_id", PRODUCT_ID_ALIASES),
        ("product_name", PRODUCT_NAME_ALIASES + (["title"] if is_catalog_file else [])),
        ("review_title", [] if is_catalog_file else REVIEW_TITLE_ALIASES),
        ("rating", RATING_ALIASES),
        ("language", LANGUAGE_ALIASES),
        ("review_date", DATE_ALIASES),
        ("review_id", REVIEW_ID_ALIASES),
    ]
    for target_col, aliases in alias_groups:
        if target_col in clean_cols:
            continue
        for alias in aliases:
            if alias in lower_to_orig and lower_to_orig[alias] not in rename_map:
                rename_map[lower_to_orig[alias]] = target_col
                break
    return rename_map
```

**How it works.** Matching is case-insensitive and whitespace-tolerant. A canonical column already present is never renamed. Each source column can be mapped only once (`lower_to_orig[alias] not in rename_map`), and for catalog files `title` is accepted as a product-name alias while review-title mapping is disabled.

#### 6.1.2 Pass 1 — separating review files from catalog files

```python
for file_idx, file_path in enumerate(csv_files, start=1):
    header_cols = [c.strip() for c in pd.read_csv(file_path, nrows=0).columns]
    has_review_col = any(a in {c.lower() for c in header_cols} for a in REVIEW_TEXT_ALIASES)
    if has_review_col:
        review_files.append((file_idx, file_path, os.path.basename(file_path)))
    else:
        catalog_files.append(file_path)
```

#### 6.1.3 Stateful micro-batching (`data/state/ingestion_state.json`)

```python
def _load_state(state_path: str) -> dict[str, Any]:
    ...
    return {"file_idx": 0, "row_offset": 0, "batch_num": 0}

def _read_micro_batch(review_files, batch_size, state_path, loop_demo=True):
    if not batch_size or batch_size <= 0:
        batches = []
        for f_idx, f_path, f_name in review_files:
            df = pd.read_csv(f_path, dtype=str, low_memory=False)
            batches.append((f_idx, f_name, 0, df))
        return batches

    state = _load_state(state_path)
    file_pos = int(state.get("file_idx", 0))
    row_offset = int(state.get("row_offset", 0))
    batch_num = int(state.get("batch_num", 0)) + 1
    ...
    while remaining > 0 and file_pos < len(review_files):
        f_idx, f_path, f_name = review_files[file_pos]
        skip = range(1, row_offset + 1) if row_offset > 0 else None
        df_slice = pd.read_csv(f_path, dtype=str, skiprows=skip, nrows=remaining, low_memory=False)
        ...
    _save_state(state_path, {
        "file_idx": file_pos,
        "row_offset": row_offset,
        "batch_num": batch_num,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    })
    return collected
```

| Behaviour | Mechanism |
|-----------|-----------|
| Full (batch) mode | `batch_size` falsy or ≤ 0 → every review file is read completely in one pass |
| Incremental mode | Persisted `file_idx` + `row_offset` + `batch_num`; each call reads the next `batch_size` rows (default `100`), spanning file boundaries if needed (`skiprows` + `nrows`) |
| Wrap-around | `loop_demo=True` (default) restarts at file 0 after the last file; `False` returns no batches |
| Batch size resolution | explicit argument → env `PIPELINE_BATCH_SIZE` → `pipeline.batch_size` in config → `100` |

#### 6.1.4 Cross-file product-name enrichment from the catalog

```python
def _lookup_catalog_names(catalog_files: list[str], needed_pids: set[str]) -> dict[str, str]:
    ...
    for f_path in catalog_files:
        if not remaining_pids:
            break
        header_cols = [c.strip() for c in pd.read_csv(f_path, nrows=0).columns]
        rmap = build_rename_map(header_cols, is_catalog_file=True)
        ...
        for chunk in pd.read_csv(f_path, usecols=[pid_orig, pname_orig], dtype=str,
                                 chunksize=100_000, low_memory=False):
            chunk = chunk.rename(columns={pid_orig: "product_id", pname_orig: "product_name"})
            chunk["product_id"] = chunk["product_id"].fillna("").str.strip()
            matched = chunk[chunk["product_id"].isin(remaining_pids)]
            for pid, pname in zip(matched["product_id"], matched["product_name"]):
                if pid in remaining_pids and is_valid_product_name(pname):
                    found[pid] = str(pname).strip()
                    remaining_pids.remove(pid)
            ...
            if not remaining_pids:
                break
        gc.collect()
    return found
```

Only the `product_id`s that are **missing a name** in the current batch are looked up; the catalog is streamed in 100,000-row chunks, loading only two columns, and the scan stops as soon as every needed id is resolved. Resolution order for `product_name`: source column → catalog lookup → fallback `Product_<product_id>`. If a file has no `product_id` at all, an id is derived from the name with `make_hash_product_id` (`PROD_` + 10 uppercase hex chars of the MD5 of the lower-cased name).

#### 6.1.5 Timestamp normalisation, IDs and validation

```python
numeric_ts = pd.to_numeric(temp_df["review_date"], errors="coerce")
ms_mask = numeric_ts > 1e11
sec_mask = (numeric_ts > 1e8) & (numeric_ts <= 1e11)
if ms_mask.any():
    temp_df.loc[ms_mask, "review_date"] = pd.to_datetime(numeric_ts[ms_mask], unit="ms", utc=True).dt.strftime("%Y-%m-%d")
if sec_mask.any():
    temp_df.loc[sec_mask, "review_date"] = pd.to_datetime(numeric_ts[sec_mask], unit="s", utc=True).dt.strftime("%Y-%m-%d")

if "review_id" not in temp_df.columns:
    temp_df["review_id"] = [
        f"REV_F{file_idx}_{i:07d}" for i in range(row_offset + 1, row_offset + n_chunk + 1)
    ]
```

```python
reasons = pd.Series("", index=temp_df.index)
reasons = reasons.where(temp_df["source"].isin(allowed_sources), reasons + "invalid_source; ")

rid_stripped = temp_df["review_id"].fillna("").astype(str).str.strip()
reasons = reasons.where(rid_stripped != "", reasons + "missing_review_id; ")
reasons = reasons.where(~rid_stripped.duplicated(keep="first"), reasons + "duplicate_review_id; ")
...
rtext_len = temp_df["review_text"].fillna("").astype(str).str.strip().str.len()
reasons = reasons.where(rtext_len >= min_len, reasons + f"text_length_lt_{min_len}; ")
...
temp_df["failure_reason"] = reasons
failed_chunk = temp_df[temp_df["failure_reason"] != ""][failed_cols]
valid_chunk = temp_df[temp_df["failure_reason"] == ""][bronze_cols].copy()
```

Validation is **vectorised and cumulative** — one row can carry several `;`-separated reasons, which the monitoring module later splits and counts individually. Valid and failed chunks are appended to disk (`mode="a"`, header only on first write, `utf-8-sig`) and memory is released per chunk (`del …; gc.collect()`), keeping memory flat for the 3.8 M-row full run. The function returns `{"total": …, "valid": …, "failed": …}`.

---

### 6.2 Bilingual Transformer Sentiment & Issue Classification — `src/ai/sentiment_analysis.py`

#### 6.2.1 Bilingual issue taxonomy

```python
ISSUE_PATTERNS = [
    ("Sizing & Fit", re.compile(r"\b(size|sizing|fit|fits|small|large|tight|loose|short|long)\b|مقاس|ضيق|واسع|صغير|كبير|قصير|طويل", re.I)),
    ("Material & Quality", re.compile(r"\b(quality|fabric|material|stitching|torn|rip|cheap|broke|damaged)\b|خامة|قماش|تقفيل|مقطوع|رديء|سيء|بلاستيك", re.I)),
    ("Shipping & Delivery", re.compile(r"\b(shipping|delivery|late|arrived|package|packaging|courier|delay)\b|توصيل|شحن|متأخر|تأخير|مندوب|تغليف", re.I)),
    ("Color & Appearance", re.compile(r"\b(color|colour|looks|picture|photo|fade|faded|design)\b|لون|الوان|ألوان|شكل|صورة|بهتان|مختلف", re.I)),
    ("Price & Value", re.compile(r"\b(price|expensive|money|worth|refund|return|overpriced)\b|سعر|غالي|فلوس|يستاهل|استرجاع|قيمة", re.I)),
]

def classify_issue_type(text: str, sentiment: str) -> str:
    for issue_label, pattern in ISSUE_PATTERNS:
        if pattern.search(text):
            return issue_label
    return "No Specific Issue" if sentiment == "POSITIVE" else "General Feedback"
```

Issue classification is **rule-based and ordered**: the first matching category wins. English keywords use word boundaries; Arabic keywords are matched as substrings. Reviews matching nothing become `No Specific Issue` (positive) or `General Feedback` (otherwise).

#### 6.2.2 Batched inference, label normalisation and `ai_rating`

```python
def predict_batch(texts, tokenizer, model, device, max_length):
    encoded = tokenizer(texts, padding=True, truncation=True,
                        max_length=max_length, return_tensors="pt").to(device)

    with torch.inference_mode():
        outputs = model(**encoded)
        probs = torch.nn.functional.softmax(outputs.logits, dim=-1)
        confidences, pred_ids = torch.max(probs, dim=-1)

    id2label = model.config.id2label
    neg_idx = next((i for i, lbl in id2label.items() if "NEG" in lbl.upper()), 0)
    neu_idx = next((i for i, lbl in id2label.items() if "NEU" in lbl.upper()), 1)
    pos_idx = next((i for i, lbl in id2label.items() if "POS" in lbl.upper()), 2)

    results = []
    for p_vec, pred_id, conf in zip(probs.tolist(), pred_ids.tolist(), confidences.tolist()):
        label = id2label[pred_id].upper()
        if "POS" in label:
            norm_label = "POSITIVE"
        elif "NEG" in label:
            norm_label = "NEGATIVE"
        else:
            norm_label = "NEUTRAL"

        expected_stars = 1.0 * p_vec[neg_idx] + 3.0 * p_vec[neu_idx] + 5.0 * p_vec[pos_idx]
        ai_rating = max(1, min(5, int(round(expected_stars))))
        results.append((norm_label, round(float(conf), 4), ai_rating))
    return results
```

The output class indices are discovered from `model.config.id2label` rather than hard-coded. `ai_rating` is the **softmax expected value** mapped to the 1/3/5 star scale and clamped to 1–5, so it is directly comparable with the customer's `rating`.

#### 6.2.3 Checkpointing, resumability and fault tolerance

```python
pending_df = df[~df["review_id"].isin(processed_ids)].copy()
...
for start_idx in range(0, total_pending, batch_size):
    batch_df = pending_df.iloc[start_idx : start_idx + batch_size]
    texts = batch_df["review_text"].fillna("").tolist()
    try:
        preds = predict_batch(texts, tokenizer, model, device, max_length)
        batch_results = list(zip(batch_df.to_dict("records"), preds))
    except Exception as batch_err:
        logger.warning(f"Batch failed at index {start_idx} ({batch_err}). Retrying row-by-row...")
        batch_results = []
        for row_dict in batch_df.to_dict("records"):
            try:
                single_pred = predict_batch([str(row_dict["review_text"])], tokenizer, model, device, max_length)[0]
                batch_results.append((row_dict, single_pred))
            except Exception as row_err:
                row_dict["failure_reason"] = f"ai_inference_error: {row_err}"
                failed_rows.append(row_dict)
    ...
    if len(buffer_rows) >= checkpoint_every:
        flush_checkpoint(buffer_rows)
        buffer_rows.clear()
```

| Feature | Behaviour |
|---------|-----------|
| Incremental | Reviews whose `review_id` is already in `gold_reviews.csv` are skipped; if none are pending the model is not even loaded |
| Checkpoint sync | Existing Gold rows whose `review_id` is no longer in Silver are removed before resuming |
| Checkpointing | Buffered rows are appended to `gold_reviews.csv` every `checkpoint_every` (1000) rows, with progress, speed (rows/s) and ETA logged |
| Resilience | A failed batch is retried **row by row**; rows that still fail go to `data/failed/failed_ai_inference.csv` with `failure_reason = ai_inference_error: …` |
| Device | `cuda` if available, else `cpu`; model set to `eval()` |
| `--limit N` | Processes only N new rows (useful for tests and the CLI `--limit` flag) |

> The Colab bulk run used `BATCH_SIZE=256`, `MAX_LENGTH=128` and FP16 autocast (handover). The local module reads `batch_size` (64) and `max_length` (128) from `config.yaml` and does not itself apply autocast.

---

### 6.3 Star Schema Warehouse Transformation — `src/transformations/warehouse_transformer.py`

#### 6.3.1 UTF-16-safe truncation

```python
def truncate_utf16(val, max_bytes: int = 500):
    if val is None or pd.isna(val) or isinstance(val, float):
        return None
    txt = str(val).strip()
    if not txt:
        return None
    return txt.encode("utf-16-le")[:max_bytes].decode("utf-16-le", errors="ignore")
```

SQL Server `NVARCHAR(n)` stores *n* UTF-16 code units. Truncating to 500 bytes (250 characters for ordinary text) guarantees fit within `NVARCHAR(255)`; 290 bytes (145 characters) fits `NVARCHAR(150)`. `errors="ignore"` drops any character that was cut in half (for example a surrogate pair), so Arabic text and emojis never produce a truncation error.

#### 6.3.2 Dimensions

```python
def build_dim_product(df: pd.DataFrame) -> pd.DataFrame:
    dim_prod = (
        df[["product_id", "product_name", "category"]]
        .drop_duplicates(subset=["product_id"], keep="first")
        .sort_values("product_id")
        .reset_index(drop=True)
    )
    dim_prod["product_name"] = dim_prod["product_name"].apply(lambda x: truncate_utf16(x, 500))
    dim_prod.insert(0, "product_key", range(1, len(dim_prod) + 1))
    return dim_prod


def build_dim_date(df: pd.DataFrame) -> pd.DataFrame:
    dates = pd.Series(sorted(pd.to_datetime(df["review_date"], errors="coerce").dropna().unique()))
    return pd.DataFrame({
        "date_key": dates.dt.strftime("%Y%m%d").astype(int),
        "full_date": dates.dt.strftime("%Y-%m-%d"),
        "year_num": dates.dt.year,
        "quarter_num": dates.dt.quarter,
        "month_num": dates.dt.month,
        "month_name": dates.dt.strftime("%B"),
    })
```

#### 6.3.3 Fact assembly and fallback mode

```python
if os.path.exists(gold_input):
    df = pd.read_csv(gold_input, dtype=str)
elif os.path.exists(silver_input):
    logger.warning("gold_reviews.csv not found yet. Running in fallback mode using silver_reviews.csv...")
    df = pd.read_csv(silver_input, dtype=str)
    for col, default_val in [("sentiment", "NEUTRAL"), ("confidence", "0.0"),
                             ("ai_rating", "3"), ("issue_type", "Unclassified")]:
        if col not in df.columns:
            df[col] = default_val
else:
    raise FileNotFoundError("Neither gold_reviews.csv nor silver_reviews.csv was found.")

dim_product = build_dim_product(df)
dim_date = build_dim_date(df)

df = df.merge(dim_product[["product_id", "product_key"]], on="product_id", how="left")
df["date_key"] = pd.to_datetime(df["review_date"], errors="coerce").dt.strftime("%Y%m%d").astype("Int64")
df["rating"] = pd.to_numeric(df["rating"], errors="coerce").astype("Int64")
df["ai_rating"] = pd.to_numeric(df.get("ai_rating", 3), errors="coerce").fillna(3).clip(1, 5).astype(int)
df["confidence"] = pd.to_numeric(df.get("confidence", 0.0), errors="coerce").fillna(0.0).round(4)
df["has_original_date"] = pd.to_numeric(df.get("has_original_date", 1), errors="coerce").fillna(1).astype(int)
```

The transformer prefers the AI-enriched Gold file; if Gold does not exist yet it falls back to Silver with neutral defaults so the schema can still be built and tested. The result is written as three UTF-8-BOM CSVs under `data/gold/warehouse_tables/` and returned as `{"dim_product", "dim_date", "fact"}`.

---

### 6.4 Resilient Azure SQL Cloud Loader — `src/database/connection.py`

#### 6.4.1 Engine and Serverless wake-up retry

```python
TRANSIENT_SQL_CODES = ("40613", "40197", "40501", "10928", "10929", "08S01", "08001",
                       "hyt00", "not currently available", "login timeout expired",
                       "timeout error", "delay in login response")

def get_sql_engine() -> Engine:
    load_dotenv()
    server = os.getenv("DB_SERVER", "localhost")
    port = os.getenv("DB_PORT", "1433")
    database = os.getenv("DB_NAME", "CustomerFeedbackDW")
    username = os.getenv("DB_USER", "sa")
    password = os.getenv("DB_PASSWORD", "")
    driver = os.getenv("DB_DRIVER", "ODBC Driver 18 for SQL Server")

    server_str = server if "database.windows.net" in server else f"{server},{port}"
    odbc_str = (
        f"DRIVER={{{driver}}};SERVER={server_str};DATABASE={database};"
        f"UID={username};PWD={password};Encrypt=yes;TrustServerCertificate=yes;Connection Timeout=60;"
    )
    return create_engine(
        f"mssql+pyodbc:///?odbc_connect={urllib.parse.quote_plus(odbc_str)}",
        fast_executemany=True,
        pool_pre_ping=True,
    )


def wait_for_azure_db(engine: Engine) -> None:
    max_retries = int(os.getenv("DB_MAX_RETRIES", "5"))
    retry_delay = int(os.getenv("DB_RETRY_DELAY", "20"))

    for attempt in range(1, max_retries + 1):
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info("Connected to SQL Server / Azure SQL Database successfully.")
            return
        except Exception as exc:
            err_msg = str(exc).lower()
            is_transient = any(code in err_msg for code in TRANSIENT_SQL_CODES)
            if is_transient and attempt < max_retries:
                logger.warning(f"Database is waking up from Serverless Auto-Pause (attempt {attempt}/{max_retries}). "
                               f"Retrying in {retry_delay}s...")
                time.sleep(retry_delay)
            else:
                raise
```

| Concern | Solution |
|---------|----------|
| Credentials | Read from `.env` (`DB_*` variables) — never hard-coded |
| Bulk insert speed | `fast_executemany=True`; `chunksize` from `database.chunk_size` (2500) for the fact load |
| Stale connections | `pool_pre_ping=True` |
| Serverless auto-pause | `wait_for_azure_db` retries up to `DB_MAX_RETRIES` (5) every `DB_RETRY_DELAY` (20 s), **only** for errors matching `TRANSIENT_SQL_CODES`; any other error is raised immediately |
| Azure host vs local server | If the server name contains `database.windows.net` no port is appended; otherwise `server,port` |

#### 6.4.2 Executing `GO`-separated DDL

```python
def execute_sql_script(engine: Engine, script_path: str) -> None:
    ...
    batches = [
        b.strip()
        for b in re.split(r"^\s*GO\s*$", sql_script, flags=re.MULTILINE | re.IGNORECASE)
        if b.strip()
    ]
    with engine.begin() as conn:
        for batch in batches:
            conn.execute(text(batch))
```

`GO` is a client-side separator in SQL Server tools, not T-SQL, so the loader splits scripts on lines containing only `GO` and executes each batch inside one transaction. The same helper deploys `warehouse_schema.sql`, `aggregations.sql` and `monitoring_schema.sql`.

#### 6.4.3 Idempotent incremental loading and key re-mapping

```python
existing_prods = pd.read_sql("SELECT product_id FROM Dim_Product", engine)
new_prods = dim_prod_df[~dim_prod_df["product_id"].isin(existing_prods["product_id"])][
    ["product_id", "product_name", "category"]
].copy()
...
db_prod_map = pd.read_sql("SELECT product_id, product_key FROM Dim_Product", engine)

existing_dates = pd.read_sql("SELECT date_key FROM Dim_Date", engine)
new_dates = dim_date_df[~dim_date_df["date_key"].isin(existing_dates["date_key"])].copy()
...
fact_df = fact_df.merge(
    dim_prod_df[["product_key", "product_id"]].rename(columns={"product_key": "local_pk"}),
    left_on="product_key", right_on="local_pk", how="left",
)
fact_df = fact_df.drop(columns=["product_key", "local_pk", "feedback_key"]).merge(
    db_prod_map, on="product_id", how="left"
).drop(columns=["product_id"])

existing_reviews = pd.read_sql("SELECT review_id FROM Fact_Customer_Feedback", engine)
new_facts = fact_df[~fact_df["review_id"].isin(existing_reviews["review_id"])].copy()
```

The CSV `product_key` values are a *local* sequence, while Azure SQL assigns its own `IDENTITY` keys. The loader therefore: (1) inserts only unseen `product_id`s; (2) reads back the authoritative `product_id → product_key` map from the database; (3) translates each fact row's local key → `product_id` → database `product_key`; (4) inserts only unseen `review_id`s. Re-running the loader never duplicates rows. After loading, `sql/aggregations.sql` is executed to refresh the three views.

---

### 6.5 Pipeline Observability & Telemetry — `src/monitoring/pipeline_monitor.py` & `src/utils/logger.py`

#### 6.5.1 Logger

```python
def get_logger(name: str, log_dir: str = "logs") -> logging.Logger:
    os.makedirs(log_dir, exist_ok=True)
    logger = logging.getLogger(name)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        logger.propagate = False
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            "%Y-%m-%d %H:%M:%S",
        )
        ch = logging.StreamHandler(sys.stdout)
        ch.setFormatter(formatter)
        logger.addHandler(ch)

        fh = logging.FileHandler(os.path.join(log_dir, "pipeline.log"), encoding="utf-8")
        fh.setFormatter(formatter)
        logger.addHandler(fh)
    return logger
```

A single format (`timestamp | level | logger name | message`) goes to both the console and `logs/pipeline.log`. The `if not logger.handlers` guard prevents duplicate handlers on repeated calls.

#### 6.5.2 Per-stage telemetry (JSON Lines)

```python
def record_stage_telemetry(run_id, stage_order, stage_name, started_at, ended_at,
                           records_in, records_out, status="SUCCESS", log_dir="logs") -> None:
    os.makedirs(log_dir, exist_ok=True)
    telemetry_file = os.path.join(log_dir, "stage_telemetry.jsonl")
    duration = round(max(0.01, (ended_at - started_at).total_seconds()), 2)
    dropped = max(0, int(records_in) - int(records_out))

    payload = {
        "run_id": run_id, "stage_order": int(stage_order), "stage_name": stage_name,
        "started_at": started_at.strftime("%Y-%m-%d %H:%M:%S"),
        "ended_at": ended_at.strftime("%Y-%m-%d %H:%M:%S"),
        "duration_seconds": duration,
        "records_in": int(records_in), "records_out": int(records_out),
        "records_dropped": dropped, "status": status,
        "run_day_of_week": started_at.strftime("%A"), "run_hour": int(started_at.hour),
    }
    with open(telemetry_file, "a", encoding="utf-8") as f:
        f.write(json.dumps(payload) + "\n")
```

The payload keys mirror the columns of `Fact_Pipeline_Runs` exactly. `collect_stage_telemetry()` merges these records with runs reconstructed from `logs/pipeline.log` by `parse_historical_logs()` (regex-based, producing `LOG_RUN_<timestamp>` ids), de-duplicates on `(run_id, stage_name)`, and writes `logs/monitoring_stage_runs.csv`. If no records exist at all, one baseline `Cloud Loading` record (`BASELINE_<date>`, 77,531 records) is emitted.

#### 6.5.3 Rejected-record analysis

```python
ERROR_LABELS = {
    "missing_or_invalid_product_name": "Schema / Missing Product Name",
    "missing_product_id": "Schema / Missing Product ID",
    "missing_review_id": "Schema / Missing Review ID",
    "duplicate_review_id": "Data Quality / Duplicate ID",
    "duplicate_review_content": "Data Quality / Duplicate Text",
    "text_length_lt_3": "Data Quality / Text Too Short",
    "invalid_rating_range": "Validation / Invalid Rating",
    "invalid_source": "Validation / Invalid Source",
    "unsupported_language": "Validation / Unsupported Language",
    "ai_inference_error": "AI Model / Inference Timeout",
}

for chunk in pd.read_csv(csv_path, usecols=["failure_reason"], dtype=str, chunksize=100_000):
    for raw_reason in chunk["failure_reason"].dropna():
        for part in str(raw_reason).split(";"):
            code = part.strip()
            if code:
                reason_counter[code] += 1
...
clean_code = raw_code.split(":")[0].strip()
category = ERROR_LABELS.get(clean_code, f"Data Quality / {clean_code}")
```

The three failed files (`failed_ingestion.csv`, `failed_cleaning.csv`, `failed_ai_inference.csv`) are streamed in chunks; multi-reason cells are split on `;`; text after `:` (e.g. exception messages) is stripped so codes aggregate cleanly; unknown codes fall back to `Data Quality / <code>`. The snapshot date, weekday and hour come from each file's modification time (UTC). Output: `logs/monitoring_errors.csv`.

#### 6.5.4 Hourly throughput

`build_hourly_throughput()` reads one timestamp column per layer — `_ingested_at` from Bronze, `_cleaned_at` from Silver (`silver_reviews.csv`), `_processed_at` from Gold — in 100,000-row chunks, buckets by date and hour, and labels the layers `Bronze (Ingested)`, `Silver (Cleaned)`, `Gold (AI Scored)`. Output: `logs/monitoring_throughput.csv`.

#### 6.5.5 Upload strategy per table

```python
runs_df = collect_stage_telemetry(config_path)
err_df = analyze_data_quality_errors(config_path)
tp_df = build_hourly_throughput(config_path)

engine = get_sql_engine()
wait_for_azure_db(engine)
execute_sql_script(engine, "sql/monitoring_schema.sql")

# 1. Upsert Fact_Pipeline_Runs
existing_pairs = set(zip(existing_runs["run_id"], existing_runs["stage_name"]))
new_runs = runs_df[~runs_df.apply(lambda r: (r["run_id"], r["stage_name"]) in existing_pairs, axis=1)].copy()

# 2. Refresh Fact_Pipeline_Errors snapshot
conn.execute(sa.text("DELETE FROM Fact_Pipeline_Errors WHERE snapshot_date = :sd"), {"sd": sd})

# 3. Refresh Fact_Pipeline_Throughput_Hourly
conn.execute(sa.text("TRUNCATE TABLE Fact_Pipeline_Throughput_Hourly"))
```

| Table | Strategy | Why |
|-------|----------|-----|
| `Fact_Pipeline_Runs` | Append only `(run_id, stage_name)` pairs not already present | Historical record; respects `UQ_Pipeline_Run_Stage` |
| `Fact_Pipeline_Errors` | Delete rows of the snapshot date(s), then append | Idempotent daily snapshot; respects `UQ_Pipeline_Errors` |
| `Fact_Pipeline_Throughput_Hourly` | `TRUNCATE`, then append the full recomputed set | Fully derived from layer timestamps |

---

### 6.6 Key Engineering Challenges & Solutions

| # | Challenge | Solution | Where |
|---|-----------|----------|-------|
| 1 | **Schema evolution v2 → v3 / v3.1** | Removed `cleaned_text`; in-place cleaning that preserves emojis/casing/punctuation; dropped `customer_id`; reject missing/`Unknown` product names; added `ai_rating`, `has_original_date`, `review_title` | Section 4.1; `cleaning.py`, `sentiment_analysis.py`, `warehouse_schema.sql` |
| 2 | **Heterogeneous CSV schemas** (10 files, different column names, no IDs, Unix timestamps, a catalog-only file) | Case-insensitive `*_ALIASES`; generated `REV_F{file_idx}_{i:07d}` ids; ms/s timestamp conversion; header-based catalog detection; cross-file `product_id → product_name` enrichment (876,611-entry lookup); stateful micro-batching via `ingestion_state.json` | `ingestion.py` |
| 3 | **Compute & cost optimisation** | Keep `silver_reviews_full.csv` (3.07 M rows) for incremental runs but run bulk inference only on a 200,000-row stratified sample on a Colab T4 GPU (~5 min); CSV checkpointing every 1000 rows; row-by-row fallback when a batch fails | `sentiment_analysis.py`, Colab |
| 4 | **Azure SQL Serverless resilience** | `wait_for_azure_db` retry on `TRANSIENT_SQL_CODES` for auto-pause wake-up; `truncate_utf16` to avoid `NVARCHAR` truncation errors; idempotent inserts de-duplicated on `product_id`, `date_key`, `review_id` | `connection.py`, `warehouse_transformer.py` |
| 5 | **Observability without a separate agent** | JSONL stage telemetry from `main.py`, log parsing for historical runs, failure-reason mining, layer-timestamp throughput, all pushed to three monitoring tables | `pipeline_monitor.py` |

---

## 7. Orchestration & Execution (CLI & Apache Airflow)

### 7.1 `main.py` — CLI Entrypoint

```python
def main():
    parser = argparse.ArgumentParser(description="AI Customer Feedback Data Pipeline (Schema v3.1)")
    parser.add_argument("--skip-ai", action="store_true", help="Skip local AI sentiment inference step")
    parser.add_argument("--skip-db", action="store_true", help="Skip uploading Star Schema to SQL Server / Azure SQL")
    parser.add_argument("--limit", type=int, default=None, help="Limit number of new rows for AI inference")
    args = parser.parse_args()

    run_start = datetime.now(timezone.utc)
    run_id = f"RUN_{run_start.strftime('%Y%m%d_%H%M%S')}"

    # Step 1: Extraction / Ingestion
    logger.info("=== Step 1: Running Ingestion (Raw -> Bronze) ===")
    t0 = datetime.now(timezone.utc)
    bronze_df = run_ingestion()
    t1 = datetime.now(timezone.utc)
    ...
    record_stage_telemetry(run_id, 1, "Extraction", t0, t1, len(bronze_df) + max(0, failed_ing), len(bronze_df))

    # Step 3: AI Sentiment Analysis
    if args.skip_ai:
        logger.info("=== Step 3: Skipped AI Sentiment Analysis (--skip-ai) ===")
    else:
        ...
        gold_df = run_sentiment_analysis(limit=args.limit)
        record_stage_telemetry(run_id, 3, "AI Inference", t0, t1, len(silver_df), len(gold_df))
    ...
    # Step 5: Cloud Loading
    if args.skip_db:
        logger.info("=== Step 5: Skipped Cloud Database Upload (--skip-db) ===")
    else:
        ...
        load_warehouse_to_sql()
        record_stage_telemetry(run_id, 5, "Cloud Loading", t0, t1, fact_count, fact_count)
```

#### CLI flags

| Flag | Effect |
|------|--------|
| *(none)* | Run all five steps |
| `--skip-ai` | Skip Step 3 (local sentiment inference); the transformer then uses the existing `gold_reviews.csv` (e.g. the Colab output) |
| `--skip-db` | Skip Step 5 (Azure SQL upload and view refresh) |
| `--limit N` | Passed to `run_sentiment_analysis(limit=N)`: only N *new* rows are scored |

Example runs:

```powershell
python main.py                          # full run
python main.py --skip-ai --skip-db      # rebuild star-schema CSVs from the existing Gold file, no cloud
python main.py --limit 500              # score only 500 new rows, then transform and load
```

#### Stages and telemetry

| Step | `stage_name` | `stage_order` | Module call | `records_in` → `records_out` |
|-----:|--------------|:-------------:|-------------|------------------------------|
| 1 | `Extraction` | 1 | `run_ingestion()` | bronze rows + failed-ingestion rows → bronze rows |
| 2 | `Cleaning` | 2 | `run_cleaning()` | bronze rows → silver rows |
| 3 | `AI Inference` | 3 | `run_sentiment_analysis(limit)` | silver rows → gold rows (skipped with `--skip-ai`) |
| 4 | `Transformation` | 4 | `run_warehouse_transformation()` | fact rows → fact rows |
| 5 | `Cloud Loading` | 5 | `load_warehouse_to_sql()` | fact rows → fact rows (skipped with `--skip-db`) |

Every run is identified as `RUN_<YYYYMMDD_HHMMSS>` (UTC) and each executed stage appends one record to `logs/stage_telemetry.jsonl`.

### 7.2 Apache Airflow DAGs

Both DAGs add `PROJECT_ROOT` (env var, default `/opt/airflow/project` if present, else `/opt/airflow`) to `sys.path`, `chdir` into it, and import pipeline modules **lazily inside each task** so the scheduler can parse the DAG files without loading PyTorch or SQL drivers.

#### 7.2.1 DAG 1 — `customer_feedback_ai_pipeline`

```mermaid
flowchart LR
    A["ingest_bronze_microbatch"] --> B["clean_silver_layer"]
    B --> C["ai_sentiment_scoring"]
    C --> D["transform_star_schema"]
    D --> E["load_to_azure_sql"]
    E --> F["update_monitoring_telemetry"]
```

```python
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
    ...
    ingest_task >> clean_task >> sentiment_task >> warehouse_task >> load_cloud_task >> telemetry_task
```

| Task ID | Callable | Pipeline function |
|---------|----------|-------------------|
| `ingest_bronze_microbatch` | `task_ingest_bronze` | `run_ingestion(batch_size=BATCH_SIZE)` (`PIPELINE_BATCH_SIZE`, default `100`) |
| `clean_silver_layer` | `task_clean_silver` | `run_cleaning()` |
| `ai_sentiment_scoring` | `task_ai_sentiment` | `run_sentiment_analysis()` |
| `transform_star_schema` | `task_transform_warehouse` | `run_warehouse_transformation()` |
| `load_to_azure_sql` | `task_load_azure_sql` | `load_warehouse_to_sql()` |
| `update_monitoring_telemetry` | `task_update_telemetry` | `collect_stage_telemetry()`, `analyze_data_quality_errors()`, `build_hourly_throughput()`, `upload_monitoring_to_azure_sql()` |

| Setting | Value | Meaning |
|---------|-------|---------|
| `schedule` | `*/5 * * * *` | Every 5 minutes |
| `start_date` / `catchup` | `2026-12-01` / `False` | No back-filling of missed intervals |
| `max_active_runs` | `1` | A new run never overlaps a running one (the micro-batch state file is not concurrency-safe) |
| `retries` / `retry_delay` | `1` / 30 s | One automatic retry |
| `execution_timeout` | 4 minutes | Fits inside the 5-minute schedule |
| `do_xcom_push` | `False` | Tasks exchange data through files, not XCom |
| Threads | `OMP_NUM_THREADS=2`, `TOKENIZERS_PARALLELISM=false` | Keeps CPU inference lightweight inside the container |

#### 7.2.2 DAG 2 — `pipeline_performance_monitoring`

```mermaid
flowchart LR
    M1["collect_stage_telemetry"] --> M4["upload_monitoring_to_azure_sql"]
    M2["analyze_data_quality_errors"] --> M4
    M3["build_hourly_throughput"] --> M4
```

```python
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
    ...
    [m1_telemetry, m2_errors, m3_throughput] >> m4_upload_cloud
```

The three analysis tasks run **in parallel** (fan-out) and the upload task waits for all three (fan-in). Timeout is 2 minutes, schedule every 5 minutes.

---

## 8. Project Directory Structure, Cloud Deployment Status & Roadmap

### 8.1 Repository Structure

```text
AI-Customer-Feedback-Pipeline/
├── .env                            # Local Azure SQL credentials (excluded from git/zip)
├── .env.example                    # Template for DB connection variables
├── .gitignore
├── requirements.txt
├── main.py                         # CLI entrypoint (supports --skip-ai, --skip-db, and --limit N)
├── Dockerfile                      # [PENDING] For Airflow containerization
├── docker-compose.yaml             # [PENDING] For Airflow orchestration
├── README.md
├── config/
│   ├── config.yaml                 # Paths, schema defaults, AI model, and DB parameters
│   └── database.yaml               # Database configuration
├── docs/
│   ├── schema_contract_v3.md       # Final Data Schema Contract (v3)
│   ├── architecture.png            # Architecture diagram
│   └── project_documentation.md    # Comprehensive project documentation
├── src/
│   ├── __init__.py
│   ├── utils/
│   │   ├── __init__.py
│   │   └── logger.py               # File + console logger (logs/pipeline.log)
│   ├── ingestion/
│   │   ├── __init__.py
│   │   └── ingestion.py            # Adaptive multi-CSV & micro-batch ingestion + catalog lookup -> Bronze
│   ├── preprocessing/
│   │   ├── __init__.py
│   │   └── cleaning.py             # In-place HTML/URL stripping (preserving emojis/casing) + lang detection -> Silver
│   ├── ai/
│   │   ├── __init__.py
│   │   └── sentiment_analysis.py   # XLM-RoBERTa sentiment, confidence, ai_rating (1-5), issue_type -> Gold
│   ├── transformations/
│   │   ├── __init__.py
│   │   ├── warehouse_transformer.py # Builds Star Schema CSVs (Dim_Product, Dim_Date, Fact_Customer_Feedback)
│   │   └── aggregations.py         # Analytical aggregations module
│   ├── database/
│   │   ├── __init__.py
│   │   └── connection.py           # SQLAlchemy + pyodbc incremental loader for Azure SQL / SQL Server
│   └── monitoring/
│       └── pipeline_monitor.py     # Stage telemetry, error analysis, hourly throughput -> Azure SQL
├── sql/
│   ├── create_tables.sql
│   ├── warehouse_schema.sql        # DDL for Dim_Product, Dim_Date, Fact_Customer_Feedback
│   ├── monitoring_schema.sql       # DDL for Fact_Pipeline_Runs, Fact_Pipeline_Errors, Fact_Pipeline_Throughput_Hourly
│   └── aggregations.sql            # Analytical Views (vw_Summary_By_Product, vw_Summary_By_Date, vw_Summary_By_Issue)
├── airflow/
│   └── dags/                       # customer_feedback_ai_pipeline & pipeline_performance_monitoring
├── tests/
│   ├── test_ingestion.py
│   ├── test_cleaning.py
│   ├── test_ai.py
│   └── test_pipeline.py
├── notebooks/
│   └── data_exploration.ipynb
├── powerbi/
│   └── dashboard.pbix              # [PENDING] Executive Power BI dashboard
├── logs/
│   ├── pipeline.log
│   └── stage_telemetry.jsonl
└── data/
    ├── raw/                        # 10 raw CSV datasets
    ├── state/                      # ingestion_state.json (micro-batch offset state)
    ├── bronze/
    │   └── bronze_reviews.csv      # 3,710,695 valid rows (full batch run)
    ├── silver/
    │   ├── silver_reviews_full.csv # 3,079,260 full cleaned rows (backup for incremental runs)
    │   └── silver_reviews.csv      # 200,000 balanced stratified sample
    ├── gold/
    │   ├── gold_reviews.csv        # 200,000 AI-enriched rows (processed on Google Colab T4 GPU)
    │   └── warehouse_tables/
    │       ├── dim_product.csv              # 97,578 rows
    │       ├── dim_date.csv                 # 4,048 rows
    │       └── fact_customer_feedback.csv   # 200,000 rows
    └── failed/
        ├── failed_ingestion.csv    # 167,451 rejected records
        ├── failed_cleaning.csv     # 631,435 rejected records
        └── failed_ai_inference.csv # Failed AI inference records (if any)
```

The monitoring module additionally writes derived files to `logs/`: `monitoring_stage_runs.csv`, `monitoring_errors.csv`, `monitoring_throughput.csv`.

### 8.2 Azure Cloud Deployment Status

Subscription: **Azure for Students** ($100 credit).

| Resource | Name | Region | Status |
|----------|------|--------|--------|
| Resource group | `rg-feedback-pipeline` | Spain Central | ✅ Created |
| Azure SQL logical server | `feedback-dw-srv2026.database.windows.net` | Spain Central | ✅ Created — SQL authentication (admin login `sqladmin`), firewall configured |
| Database | `CustomerFeedbackDW` | — | ❌ **Not yet created** |

**The `Conflict` error.** The first attempt to create `CustomerFeedbackDW` failed with `Conflict`. The cause: the **Free Offer** (`Apply offer`) was selected, but Free Offer capacity is restricted in `Spain Central`.

**Resolution options (as decided in the handover):**

1. Create `CustomerFeedbackDW` on the existing server `feedback-dw-srv2026` using **Serverless with a 1-hour auto-pause and *without* `Apply offer`**; or
2. Use `Apply offer` in a region where the free offer is available — `North Europe`, `West Europe` or `East US`.

> **Security.** The admin password is intentionally not reproduced in this document; it belongs only in the git-ignored `.env` (`DB_PASSWORD`). The planned team firewall rule (`0.0.0.0`–`255.255.255.255`) opens the server to every IP address, so it should be treated as a temporary convenience and tightened afterwards.

### 8.3 Remaining Roadmap

| # | Task | Details | Status |
|---|------|---------|--------|
| 1 | **Create `CustomerFeedbackDW`** and deploy the warehouse | Create the database (see 8.2); configure `.env`; run `python -m src.database.connection` to deploy `sql/warehouse_schema.sql` and upload the 200,000 rows; refresh `sql/aggregations.sql`; open team firewall rules | ⏳ Pending |
| 2 | **Power BI dashboard** | Build `powerbi/dashboard.pbix` connected to Azure SQL: `Fact_Customer_Feedback`, `Dim_Product`, `Dim_Date`, and the 3 analytical views | ⏳ Pending |
| 3 | **Dockerize Airflow** | Finalize `Dockerfile`, `docker-compose.yaml` and Airflow orchestration for automated incremental runs (the two DAGs are already written) | ⏳ Pending |

```mermaid
flowchart LR
    A["Done<br/>Medallion pipeline code<br/>200k Gold rows<br/>Star schema CSVs<br/>Monitoring module<br/>2 Airflow DAGs<br/>Azure RG and SQL server"] --> B["1. Create CustomerFeedbackDW<br/>deploy schema and upload"]
    B --> C["2. Power BI dashboard<br/>powerbi/dashboard.pbix"]
    B --> D["3. Dockerize Airflow<br/>automated incremental runs"]
```

---

## 9. Appendix: Configuration, Environment Variables & Implementation Notes

### 9.1 `config/config.yaml`

```yaml
paths:
  raw_dir: "data/raw/"
  bronze_dir: "data/bronze/"
  silver_dir: "data/silver/"
  gold_dir: "data/gold/"
  failed_dir: "data/failed/"
  logs_dir: "logs/"

schema_defaults:
  category: "Fashion"
  default_source: "Kaggle_Real"
  min_text_length: 3

ai_model:
  sentiment_model: "cardiffnlp/twitter-xlm-roberta-base-sentiment"
  batch_size: 64
  max_length: 128
  checkpoint_every: 1000

database:
  schema_path: "sql/warehouse_schema.sql"
  views_path: "sql/aggregations.sql"
  chunk_size: 2500
```

| Section | Key | Used by |
|---------|-----|---------|
| `paths` | `raw_dir`, `bronze_dir`, `silver_dir`, `gold_dir`, `failed_dir`, `logs_dir` | All modules |
| `schema_defaults` | `category`, `default_source`, `min_text_length` | `ingestion.py` (overrides in-code defaults `Fashion`, `Amazon_Scraped`, `5`) |
| `ai_model` | `sentiment_model`, `batch_size`, `max_length`, `checkpoint_every` | `sentiment_analysis.py` |
| `database` | `schema_path`, `views_path`, `chunk_size` | `connection.py` |

`ingestion.py` also supports `paths.state_dir` (default `data/state`) and a `pipeline` section (`batch_size` default `100`, `loop_demo` default `True`); neither is set in the shipped `config.yaml`, so the in-code defaults apply.

### 9.2 Environment Variables

| Variable | Default | Used by |
|----------|---------|---------|
| `DB_SERVER` | `localhost` | `get_sql_engine()` |
| `DB_PORT` | `1433` | `get_sql_engine()` (ignored for `*.database.windows.net`) |
| `DB_NAME` | `CustomerFeedbackDW` | `get_sql_engine()` |
| `DB_USER` | `sa` | `get_sql_engine()` |
| `DB_PASSWORD` | *(empty)* | `get_sql_engine()` |
| `DB_DRIVER` | `ODBC Driver 18 for SQL Server` | `get_sql_engine()` |
| `DB_MAX_RETRIES` | `5` | `wait_for_azure_db()` |
| `DB_RETRY_DELAY` | `20` (seconds) | `wait_for_azure_db()` |
| `PIPELINE_BATCH_SIZE` | `100` | `run_ingestion()`, Airflow DAG 1 |
| `PROJECT_ROOT` | `/opt/airflow/project` if it exists, else `/opt/airflow` | Both Airflow DAGs |

### 9.3 Useful Commands

```powershell
pip install -r requirements.txt

python main.py                                   # end-to-end run
python main.py --skip-ai --skip-db               # local build only
python -m src.ai.sentiment_analysis --limit 1000 # score 1000 new Silver rows
python -m src.database.connection                # deploy schema + incremental load + refresh views
python -m src.monitoring.pipeline_monitor        # collect + upload monitoring tables
```

### 9.4 Implementation Notes Observed in the Supplied Code

These are factual observations from reading the supplied sources, recorded so that future maintainers can verify and reconcile them:

1. **Full vs micro-batch ingestion.** `run_ingestion()` reads the entire dataset only when the resolved batch size is `0`/falsy. With `config.yaml` as shipped and no `PIPELINE_BATCH_SIZE`, the default is a 100-row micro-batch. The 3,710,695-row Bronze file therefore corresponds to a full-batch run.
2. **Return type of `run_ingestion()`.** The supplied function returns a stats dictionary (`total`, `valid`, `failed`), whereas `main.py` applies `len()` to the returned value as if it were a DataFrame. The two should be aligned.
3. **Historical-log parser.** `parse_historical_logs()` matches log lines beginning `Ingestion completed:` / `Cleaning completed:`; the supplied micro-batch ingestion logs `Micro-batch ingestion completed (batch_size=…)`, which that pattern does not match. Stage records for new runs are captured through `record_stage_telemetry()` instead.
4. **Batch-size settings differ by environment.** `config.yaml` has `batch_size: 64` for local/Airflow inference; the Colab bulk run used `BATCH_SIZE=256`.
5. **Minimum text length.** The in-code default is `5`; the shipped `config.yaml` sets `min_text_length: 3`, which is what produces the `text_length_lt_3` code that the monitoring label map expects.
6. **Duplicate-ID check scope.** `duplicate_review_id` is evaluated within each processed chunk (per file in full mode, per micro-batch in incremental mode); cross-batch uniqueness is enforced later by the `UNIQUE` constraint and the pre-insert `review_id` filter in the loader.
7. **Source not supplied.** `cleaning.py`, `aggregations.py`, the test suite, the Colab notebook and the stratified-sampling step are referenced by the handover but their code was not provided, so their internals are not documented here.
