import argparse
from datetime import datetime, timezone
import os
import pandas as pd
from src.utils.logger import get_logger
from src.ingestion.ingestion import run_ingestion
from src.preprocessing.cleaning import run_cleaning
from src.ai.sentiment_analysis import run_sentiment_analysis
from src.transformations.warehouse_transformer import run_warehouse_transformation
from src.database.connection import load_warehouse_to_sql
from src.monitoring.pipeline_monitor import record_stage_telemetry

logger = get_logger("main_pipeline")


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
    failed_ing = sum(1 for _ in open("data/failed/failed_ingestion.csv", encoding="utf-8-sig")) - 1 if os.path.exists("data/failed/failed_ingestion.csv") else 0
    record_stage_telemetry(run_id, 1, "Extraction", t0, t1, len(bronze_df) + max(0, failed_ing), len(bronze_df))

    # Step 2: Cleaning
    logger.info("=== Step 2: Running Cleaning (Bronze -> Silver) ===")
    t0 = datetime.now(timezone.utc)
    silver_df = run_cleaning()
    t1 = datetime.now(timezone.utc)
    record_stage_telemetry(run_id, 2, "Cleaning", t0, t1, len(bronze_df), len(silver_df))

    # Step 3: AI Sentiment Analysis
    if args.skip_ai:
        logger.info("=== Step 3: Skipped AI Sentiment Analysis (--skip-ai) ===")
    else:
        logger.info("=== Step 3: Running AI Sentiment Analysis (Silver -> Gold) ===")
        t0 = datetime.now(timezone.utc)
        gold_df = run_sentiment_analysis(limit=args.limit)
        t1 = datetime.now(timezone.utc)
        record_stage_telemetry(run_id, 3, "AI Inference", t0, t1, len(silver_df), len(gold_df))

    # Step 4: Star Schema Transformation
    logger.info("=== Step 4: Building Gold Star Schema v3.1 Tables ===")
    t0 = datetime.now(timezone.utc)
    wh = run_warehouse_transformation()
    t1 = datetime.now(timezone.utc)
    fact_count = len(wh["fact"])
    record_stage_telemetry(run_id, 4, "Transformation", t0, t1, fact_count, fact_count)

    # Step 5: Cloud Loading
    if args.skip_db:
        logger.info("=== Step 5: Skipped Cloud Database Upload (--skip-db) ===")
    else:
        logger.info("=== Step 5: Uploading Star Schema & Views to Azure SQL ===")
        t0 = datetime.now(timezone.utc)
        load_warehouse_to_sql()
        t1 = datetime.now(timezone.utc)
        record_stage_telemetry(run_id, 5, "Cloud Loading", t0, t1, fact_count, fact_count)

    logger.info(f"=== End-to-End Pipeline Execution ({run_id}) Finished Successfully ===")


if __name__ == "__main__":
    main()
