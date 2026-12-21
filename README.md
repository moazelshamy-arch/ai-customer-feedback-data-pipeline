<p align="center">
  <img src="assets/hero.svg" alt="AI Customer Feedback Data Pipeline: animated banner" width="100%"/>
</p>

<p align="center">
  <img alt="Python" src="https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white"/>
  <img alt="Airflow" src="https://img.shields.io/badge/Apache%20Airflow-2.9.3-017CEE?logo=apacheairflow&logoColor=white"/>
  <img alt="Docker" src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white"/>
  <img alt="pandas" src="https://img.shields.io/badge/pandas-2.1.4-150458?logo=pandas&logoColor=white"/>
  <img alt="Model" src="https://img.shields.io/badge/Hugging%20Face-XLM--RoBERTa-FFD21E?logo=huggingface&logoColor=black"/>
  <img alt="Azure SQL" src="https://img.shields.io/badge/Azure%20SQL-Star%20Schema%20v3.1-0078D4?logo=microsoftazure&logoColor=white"/>
  <img alt="Power BI" src="https://img.shields.io/badge/Power%20BI-5%20report%20pages-F2C811?logo=powerbi&logoColor=black"/>
  <br/>
  <img alt="Program" src="https://img.shields.io/badge/DEPI-Round%205%20%7C%20Data%20Engineer-0EA5C6"/>
  <img alt="Group" src="https://img.shields.io/badge/Group-GHR5__AIS5__S2-14B8A6"/>
  <img alt="Last commit" src="https://img.shields.io/github/last-commit/moazelshamy-arch/ai-customer-feedback-data-pipeline?color=0EA5C6"/>
  <img alt="Repo size" src="https://img.shields.io/github/repo-size/moazelshamy-arch/ai-customer-feedback-data-pipeline?color=3D5573"/>
  <img alt="Top language" src="https://img.shields.io/github/languages/top/moazelshamy-arch/ai-customer-feedback-data-pipeline?color=3776AB"/>
</p>

# AI Customer Feedback Data Pipeline

An automated, end-to-end data engineering pipeline that turns raw, multilingual (English + Arabic) customer product reviews from **9 differently shaped CSV sources** into an analytics-ready **Azure SQL star schema**, AI sentiment scores, pipeline monitoring tables, and **Power BI** dashboards.

> **Graduation project:** DEPI Round 5, Microsoft Data Engineer Track (Group `GHR5_AIS5_S2`).

## Key numbers at a glance

Four **different populations**. Do not add them together or read them as one funnel.

<table>
<tr>
<td align="center" width="25%"><h2>3,878,146</h2><b>raw review rows read</b><br/><sub>9 core review CSVs<br/>(the 10th CSV is the product catalog)</sub></td>
<td align="center" width="25%"><h2>200,000</h2><b>reviews AI-scored</b><br/><sub>balanced sample<br/>Colab T4 GPU, ~5 minutes</sub></td>
<td align="center" width="25%"><h2>~77.7K</h2><b>facts in Azure SQL demo</b><br/><sub>README snapshot<br/>(<code>Fact_Customer_Feedback</code>)</sub></td>
<td align="center" width="25%"><h2>3,503,418</h2><b>rejected records logged</b><br/><sub>quarantine tallies in<br/><code>logs/monitoring_errors.csv</code></sub></td>
</tr>
</table>

## How the data flows

<p align="center">
  <img src="assets/pipeline-flow.svg" alt="Animated Medallion flow: Raw Sources, Bronze, Silver, AI Sentiment, Gold, Azure SQL DW, Power BI" width="100%"/>
</p>

| Stage | What happens | Code |
| :-- | :-- | :-- |
| **Raw → Bronze** | Maps aliases from 9 schemas, validates `review_id`, `product_id`, `product_name`, `review_text`, `source` and the 1–5 `rating` range, stamps `_ingested_at` and `source`, and quarantines bad rows to `data/failed/` with reason codes. | `src/ingestion/ingestion.py` |
| **Bronze → Silver** | Strips HTML and URLs, flags duplicates and too-short text, detects EN/AR, normalizes dates. | `src/preprocessing/cleaning.py` |
| **AI Sentiment** (between Silver and Gold) | `cardiffnlp/twitter-xlm-roberta-base-sentiment` returns **sentiment label + confidence**. Python rules add the **issue type** (sizing, quality, shipping, color, price, packaging, customer service) and derive a 1–5 `ai_rating` clamped to the valid range. | `src/ai/sentiment_analysis.py` |
| **Gold** | Saves flat AI-enriched reviews to `data/gold/`, then builds Star Schema tables. | `src/transformations/warehouse_transformer.py` |
| **Azure SQL DW** | `CustomerFeedbackDW`: star schema tables + 3 analytical views. Loaded through staging tables and a `MERGE` on `review_id` (new rows are inserted, existing rows are updated). | `src/database/connection.py`, `sql/` |
| **Power BI** | Reads the warehouse. 2 dashboards, 5 report pages. | `powerbi/*.pbix` |

> **Data-quality note:** ingestion is deliberately strict. Most rejected rows (see `logs/monitoring_errors.csv`) fail `missing_or_invalid_product_name`: a review without a usable product name (missing, or just repeating the review text) is quarantined in `data/failed/`. When only a product ID is present, the name falls back to `Product_<id>`. Check the failure reasons there before changing this rule.

## Data warehouse model (`CustomerFeedbackDW`)

```mermaid
erDiagram
    Dim_Product ||--o{ Fact_Customer_Feedback : product_key
    Dim_Date ||--o{ Fact_Customer_Feedback : date_key
    Fact_Customer_Feedback ||..o{ vw_Summary_By_Product : feeds
    Fact_Customer_Feedback ||..o{ vw_Summary_By_Date : feeds
    Fact_Customer_Feedback ||..o{ vw_Summary_By_Issue : feeds

    Dim_Product {
        int product_key PK
        varchar product_id UK
        nvarchar product_name
        nvarchar category
    }
    Dim_Date {
        int date_key PK
        date full_date UK
        int year_num
        int quarter_num
        int month_num
        varchar month_name
    }
    Fact_Customer_Feedback {
        int feedback_key PK
        varchar review_id UK
        int product_key FK
        int date_key FK
        bit has_original_date
        nvarchar review_title
        varchar language
        int rating
        int ai_rating
        varchar sentiment
        decimal confidence
        nvarchar issue_type
        varchar source
        datetime2 _processed_at
    }
    Fact_Pipeline_Runs {
        varchar run_id
        varchar stage_name
        datetime2 started_at
        decimal duration_seconds
        bigint records_in
        bigint records_out
        bigint records_dropped
        varchar status
    }
    Fact_Pipeline_Errors {
        date snapshot_date
        varchar stage_name
        varchar error_category
        varchar raw_failure_code
        bigint error_count
    }
    Fact_Pipeline_Throughput_Hourly {
        date activity_date
        int hour_of_day
        varchar layer_name
        bigint records_processed
    }
    vw_Summary_By_Product
    vw_Summary_By_Date
    vw_Summary_By_Issue
```

**2 dimensions** (`Dim_Date`, `Dim_Product`) · **4 facts** (`Fact_Customer_Feedback` + 3 `Fact_Pipeline_*` monitoring facts) · **3 analytical views** (`vw_Summary_By_Product`, `vw_Summary_By_Date`, `vw_Summary_By_Issue`). The warehouse stores and aggregates the data; Power BI turns it into visuals.

## Execution model: full dataset on Colab, micro-batches on Airflow

The large run was done in the cloud, not inside Airflow, because AI scoring is slow on CPU. Raw -> Bronze -> Silver were produced first, the Silver file was uploaded to Google Drive, and a Google Colab (T4 GPU) notebook scored a balanced **200,000-review** sample with the XLM-RoBERTa sentiment model and saved the Gold file back to Drive. That Gold file feeds the star schema build and the Azure SQL load.

The Airflow DAGs run the same pipeline code locally on **100-row micro-batches every 5 minutes**. This is intentional: it proves the automated flow (ingest -> clean -> AI -> warehouse -> Azure SQL -> monitoring) works end to end without a GPU. To process more rows per run, raise `PIPELINE_BATCH_SIZE` or lengthen the DAG schedule.

## Orchestration: 2 Airflow DAGs

```mermaid
flowchart LR
    subgraph D1["DAG 1: customer_feedback_ai_pipeline (*/5 * * * *)"]
      direction LR
      A[ingest_data] --> B[clean_data] --> C[analyze_sentiment] --> D[transform_warehouse] --> E[load_to_azure_sql] --> F[update_monitoring_telemetry]
    end
    subgraph D2["DAG 2: pipeline_performance_monitoring (*/5 * * * *)"]
      direction LR
      M1[collect_stage_telemetry] --> U[upload_monitoring_to_azure_sql]
      M2[analyze_data_quality_errors] --> U
      M3[build_hourly_throughput] --> U
    end
```

Both DAGs use `max_active_runs=1` and `catchup=False`. DAG 1 processes **100-row micro-batches** (`PIPELINE_BATCH_SIZE`) tracked by a cursor in `data/state/ingestion_state.json`.

<details>
<summary><b>Docker / Airflow Quickstart</b></summary>

<br/>

**Prerequisites:** Docker Desktop, an Azure SQL Database (or SQL Server) you can reach, and your raw CSVs placed in `data/raw/` (raw data is not tracked by Git).

```bash
# 1. Configure credentials (compose mounts .env, so the file must exist)
cp .env.example .env            # then edit DB_SERVER, DB_NAME, DB_USER, DB_PASSWORD ...

# 2. Build the Airflow image (Python 3.11, Airflow 2.9.3, CPU PyTorch, ODBC Driver 18)
docker compose up -d --build

# 3. One-time: create the schema, monitoring tables and views in Azure SQL (idempotent, never drops data)
docker compose exec airflow-scheduler python -m src.database.connection --init-only

# 4. One-time: pre-cache the XLM-RoBERTa weights (~1.1 GB) so tasks do not time out
docker compose exec -e HF_HUB_DISABLE_XET=1 airflow-scheduler python -c \
  "from transformers import AutoTokenizer, AutoModelForSequenceClassification as M; m='cardiffnlp/twitter-xlm-roberta-base-sentiment'; AutoTokenizer.from_pretrained(m); M.from_pretrained(m); print('Model cached')"

# 5. Start both DAGs
docker compose exec airflow-scheduler airflow dags unpause customer_feedback_ai_pipeline
docker compose exec airflow-scheduler airflow dags unpause pipeline_performance_monitoring
```

Open **http://localhost:8080**. The compose file creates an `admin` user; **change that password before sharing the stack.**

**Safe shutdown:**

```bash
docker compose exec airflow-scheduler airflow dags pause customer_feedback_ai_pipeline
docker compose exec airflow-scheduler airflow dags pause pipeline_performance_monitoring
docker compose stop
```

**Run without Airflow (CLI):**

```bash
python main.py --skip-ai --skip-db      # ingest, clean, transform only
python main.py --batch-size 500 --limit 500   # ingest 500 rows, score up to 500 pending rows, then load to Azure SQL
```

</details>

<details>
<summary><b>Module Guide</b></summary>

<br/>

| Module | File | Responsibility |
| :-- | :-- | :-- |
| `ingestion` | `src/ingestion/ingestion.py` | Alias mapping, validation, quarantine, micro-batch cursor, catalog name lookup |
| `cleaning` | `src/preprocessing/cleaning.py` | HTML/URL stripping, duplicate and length checks, EN/AR language, date fallback |
| `sentiment_analysis` | `src/ai/sentiment_analysis.py` | Model inference, `ai_rating`, rule-based issue type, checkpointed Gold output |
| `warehouse_transformer` | `src/transformations/warehouse_transformer.py` | Builds `dim_product`, `dim_date`, `fact_customer_feedback` CSVs |
| `connection` | `src/database/connection.py` | Azure SQL engine, auto-pause retry, schema/views deployment (`python -m src.database.connection`), MERGE load |
| `pipeline_monitor` | `src/monitoring/pipeline_monitor.py` | Stage telemetry, error analysis, hourly throughput, upload to `Fact_Pipeline_*` |
| orchestration | `main.py`, `airflow/dags/*.py` | CLI entry point and the 2 DAGs |

</details>

<details>
<summary><b>Config &amp; Schema Reference</b></summary>

<br/>

**`config/config.yaml`**

| Key | Value | Meaning |
| :-- | :-- | :-- |
| `paths.*_dir` | `data/raw`, `bronze`, `silver`, `gold`, `failed`, `logs` | Layer folders |
| `schema_defaults` | `category: Fashion`, `default_source: Kaggle_Real`, `min_text_length: 3` | Ingestion defaults |
| `ai_model` | `cardiffnlp/twitter-xlm-roberta-base-sentiment`, `batch_size: 64`, `max_length: 128`, `checkpoint_every: 1000` | Inference settings |
| `database` | `schema_path`, `views_path`, `chunk_size: 2500` | Warehouse load settings |

**Environment variables** (`.env.example`): `ENV_MODE`, `DB_SERVER`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `DB_DRIVER`. Optional: `DB_MAX_RETRIES` (5), `DB_RETRY_DELAY` (20 s), `PIPELINE_BATCH_SIZE` (100).

**Analytical views** (`sql/aggregations.sql`)

| View | Grain |
| :-- | :-- |
| `vw_Summary_By_Product` | one row per product: sentiment counts and percentages, average customer rating, AI rating, confidence |
| `vw_Summary_By_Date` | one row per date: sentiment counts and percentages, averages, plus `verified_date_reviews` (reviews that had an original date) |
| `vw_Summary_By_Issue` | one row per issue type: sentiment counts and percentages, averages, distinct products, share of all reviews |

**Issue types assigned by rules:** Sizing & Fit, Quality & Durability, Shipping & Delivery, Color & Appearance, Price & Value, Packaging, Customer Service, plus `No Issue` (positive reviews) and `General` (fallback).

</details>

<details>
<summary><b>Monitoring &amp; Alerts</b></summary>

<br/>

| Table | Captures | Feeds |
| :-- | :-- | :-- |
| `Fact_Pipeline_Runs` | Per-stage start, end, duration, records in/out/dropped, status | Power BI performance page |
| `Fact_Pipeline_Errors` | Rejected-record counts by stage, category, and reason code | Data-quality visuals |
| `Fact_Pipeline_Throughput_Hourly` | Records processed per hour and layer | Throughput heatmap |

Rejected rows are written to `data/failed/` (`failed_ingestion.csv`, `failed_cleaning.csv`, `failed_ai_inference.csv`) with a `failure_reason` column.

**Alerts:** automatic e-mail or chat alerts are **not configured yet** (`email_on_failure` is `False` in both DAGs). Today, failures are visible in the Airflow UI, in `Fact_Pipeline_Runs.status`, and in the Power BI performance page.

</details>

<details>
<summary><b>Verified Metrics vs. Full Scope</b></summary>

<br/>

Every number below is traced to a repo file. Items marked ⚠ have more than one value in the repo and should be reconciled before the final presentation.

| Metric | Value | Source | Status |
| :-- | --: | :-- | :-: |
| Raw review rows (9 core review CSVs) | **3,878,146** | `docs/project_documentation.md` §5.2, `logs/monitoring_stage_runs.csv` | ✅ |
| Product catalog file | 1 CSV (Myntra), 876,611 `product_id → name` mappings | docs §5.1–5.2 | ✅ |
| Full project scope | "4–5M rows incl. catalog" | Team statement; not written in the repo | ⚠ |
| Valid Bronze rows | 3,710,695 (docs) vs 218,932 (stage log) | docs §5.2 vs `logs/monitoring_stage_runs.csv` | ⚠ |
| Silver (full) | 3,079,260 (3,054,752 `en` + 24,508 `ar`) | docs §5.2, §1.4 | ✅ |
| AI-scored sample | **200,000** balanced, Colab T4 GPU, ~5 min | docs §5.3–5.4 | ✅ |
| Local star-schema CSVs | `Dim_Product` 97,578 · `Dim_Date` 4,048 · Fact 200,000 | docs §5.2 | ✅ |
| Azure SQL demo snapshot | `Fact_Customer_Feedback` **~77.7K** (README says 77,730+); `Dim_Product` 2,240+ | README snapshot | ⚠ |
| Quarantine tallies | **3,503,418** (3,496,044 ingestion + 7,374 cleaning), 7 rows, 6 distinct reason codes | `logs/monitoring_errors.csv` | ⚠ |
| Power BI | 5 report pages: 4 analytics (`Pipeline1 dashboard.pbix`) + 1 performance (`Performance dashboard.pbix`) | `powerbi/` | ✅ |

The quarantine figure counts **reason tallies** (a row that fails two checks is counted twice). The documentation reports a different reconciliation for a full run (167,451 ingestion + 631,435 cleaning rejects), so quote the source file next to the number.

</details>

<details>
<summary><b>Team &amp; Credits</b></summary>

<br/>

| English name | Arabic name | Role |
| :-- | :--: | :-- |
| **Moaz Wael Elshamy** | معاذ وائل الشامي | Team Leader |
| Sami Khaled Abo Sharif | سامي خالد أبو شريف | Team Member |
| Rofayda Abdelmoneim Abuelenin | روفيدة عبد المنعم أبو العنين | Team Member |
| Rahma Abdelhamed Abdelrazek Zaian | رحمة عبد الحميد عبد الرازق زيان | Team Member |
| Ahmed Ayman AbdElmawgod Aborahma | أحمد أيمن عبد الموجود أبو رحمة | Team Member |
| Youssef Hamdy Sallam | يوسف حمدي سلام | Team Member |
| **Mostafa Ashraf** | مصطفى أشرف | Instructor |

Built for the **DEPI Round 5, Microsoft Data Engineer Track** (Group `GHR5_AIS5_S2`).

</details>

## Repository map

```text
├── airflow/dags/          2 DAGs (customer_feedback_dag.py, pipeline_monitoring_dag.py)
├── assets/                README animations (hero.svg, pipeline-flow.svg)
├── config/                config.yaml, database.yaml.example
├── data/samples/          raw / bronze / silver / gold samples (25 rows each)
├── docs/                  project_documentation.md (full design notes)
├── logs/                  monitoring_*.csv snapshots
├── powerbi/               Pipeline1 dashboard.pbix, Performance dashboard.pbix
├── sql/                   warehouse_schema.sql, aggregations.sql, monitoring_schema.sql
├── src/                   ai, database, ingestion, monitoring, preprocessing, transformations, utils
├── tests/                 test_smoke.py (logger + SQL batch splitter) and empty stubs for the rest
├── Dockerfile · docker-compose.yaml · docker-compose.override.yml
├── main.py                CLI entry point
└── requirements.txt · .env.example
```

## Latest update

- **Azure SQL bootstrap:** `python -m src.database.connection` now deploys `warehouse_schema.sql`, `monitoring_schema.sql` and `aggregations.sql` (idempotent). It then loads the warehouse CSVs; add `--init-only` to deploy without loading.
- **Logging fix:** `setup_logger` was imported in several modules but did not exist, so a silent fallback logger was used. It now exists in `src/utils/common.py`, and logs are written to `logs/pipeline.log`.
- **Telemetry fix:** the main DAG now records real `records_in` / `records_out` per stage and writes a `FAILED` row when a stage raises.
- **README sync:** DAG task names, issue types, view descriptions, load behaviour (`MERGE`) and the CLI example now match the code. Added the Colab-vs-Airflow execution model and a data-quality note on strict ingestion.
- **Tests:** added `tests/test_smoke.py`. Run `python -m pytest tests/test_smoke.py -q`.
- **Module entry points:** `python -m src.ai.sentiment_analysis`, `python -m src.transformations.warehouse_transformer` and `python -m src.monitoring.pipeline_monitor` now actually run their stage (before, they exited silently without doing anything).
