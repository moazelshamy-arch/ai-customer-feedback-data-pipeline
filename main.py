"""End-to-end orchestrator for AI Customer Feedback Data Pipeline.

Stages:
1. Ingestion (Raw -> Bronze)
2. Cleaning & Normalization (Bronze -> Silver)
3. AI Sentiment & Issue Classification (Silver -> Gold)
4. Star Schema Warehouse Transformation (Gold -> Dim/Fact CSVs)
5. Azure SQL Warehouse Loading (MERGE via staging tables)
6. Optional Monitoring Telemetry Collection / Azure SQL Upload (--monitor)
"""

from __future__ import annotations

import argparse
import csv
import inspect
import logging
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Optional

import pandas as pd
import yaml

from src.ai.sentiment_analysis import run_sentiment_analysis
from src.database.connection import load_warehouse_to_sql
from src.monitoring.pipeline_monitor import (
    analyze_data_quality_errors,
    build_hourly_throughput,
    collect_stage_telemetry,
    record_stage_telemetry,
    upload_monitoring_to_azure_sql,
)
from src.preprocessing.cleaning import run_cleaning
from src.transformations.warehouse_transformer import run_warehouse_transformation
from src.utils.common import load_config

from src.ingestion.ingestion import run_ingestion

try:
    from src.transformations.aggregations import build_gold_summaries
except ImportError:  # pragma: no cover
    build_gold_summaries = None  # type: ignore

try:
    from src.utils.common import setup_logger
except ImportError:  # pragma: no cover
    def setup_logger(name: str, log_dir: Optional[str] = None) -> logging.Logger:
        lg = logging.getLogger(name)
        lg.setLevel(logging.INFO)
        if not lg.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s"))
            lg.addHandler(handler)
        return lg


def _call_supported(fn: Callable[..., Any], **candidates: Any) -> Any:
    sig = inspect.signature(fn)
    params = sig.parameters
    accepts_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    kwargs = {
        k: v
        for k, v in candidates.items()
        if (accepts_var_kw or k in params) and v is not None
    }
    return fn(**kwargs)


def _count_csv_rows(path: Path) -> int:
    if not path.exists() or path.stat().st_size == 0:
        return 0
    count = 0
    with open(path, "r", encoding="utf-8-sig", errors="replace", newline="") as fh:
        reader = csv.reader(fh)
        next(reader, None)  # skip header
        for _ in reader:
            count += 1
    return count


def _count_dir_csv_rows(folder: Path) -> int:
    if not folder.exists():
        return 0
    return sum(_count_csv_rows(p) for p in folder.glob("*.csv") if p.is_file())


def _run_silver_fallback_warehouse(
    cfg: Dict[str, Any],
    silver_path: Path,
    warehouse_dir: Path,
    logger: logging.Logger,
) -> Dict[str, pd.DataFrame]:
    """Build Star Schema CSVs from Silver without mutating real cumulative gold_reviews.csv."""
    logger.warning(
        "Running --allow-silver-fallback in isolated temp dir (real gold_reviews.csv remains untouched)."
    )
    silver_df = pd.read_csv(silver_path, dtype=str, encoding="utf-8-sig")
    silver_df["sentiment"] = "NEUTRAL"
    silver_df["confidence"] = "0.0"
    silver_df["ai_rating"] = "3"
    silver_df["issue_type"] = "General"
    silver_df["all_issues"] = ""
    silver_df["_model_name"] = "silver_fallback"
    silver_df["_enriched_at"] = datetime.now(timezone.utc).isoformat()

    with tempfile.TemporaryDirectory() as tmp_str:
        tmp_gold = Path(tmp_str) / "gold"
        tmp_gold.mkdir(parents=True, exist_ok=True)
        silver_df.to_csv(tmp_gold / "gold_reviews.csv", index=False, encoding="utf-8-sig")
        tmp_cfg = dict(cfg)
        tmp_paths = dict(cfg.get("paths", {}))
        tmp_paths["gold_dir"] = str(tmp_gold)
        tmp_paths["warehouse_dir"] = str(warehouse_dir)
        tmp_cfg["paths"] = tmp_paths
        tmp_cfg_path = Path(tmp_str) / "config.yaml"
        tmp_cfg_path.write_text(yaml.safe_dump(tmp_cfg, allow_unicode=True), encoding="utf-8")
        return run_warehouse_transformation(config_path=str(tmp_cfg_path))


def run_pipeline(
    config_path: str = "config/config.yaml",
    batch_size: Optional[int] = None,
    limit: Optional[int] = None,
    skip_ai: bool = False,
    skip_db: bool = False,
    allow_silver_fallback: bool = False,
    monitor: bool = False,
) -> Dict[str, Any]:
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    cfg = load_config(config_path)
    paths = cfg.get("paths", {})
    raw_dir = Path(paths.get("raw_dir", "data/raw"))
    bronze_dir = Path(paths.get("bronze_dir", "data/bronze"))
    silver_dir = Path(paths.get("silver_dir", "data/silver"))
    gold_dir = Path(paths.get("gold_dir", "data/gold"))
    warehouse_dir = Path(paths.get("warehouse_dir") or (gold_dir / "warehouse_tables"))
    failed_dir = Path(paths.get("failed_dir", "data/failed"))
    log_dir = str(paths.get("logs_dir", "logs"))

    for d in (bronze_dir, silver_dir, gold_dir, warehouse_dir, failed_dir, Path(log_dir)):
        d.mkdir(parents=True, exist_ok=True)

    logger = setup_logger("pipeline", log_dir)
    run_id = f"RUN_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
    logger.info("Starting pipeline run_id=%s | config=%s", run_id, config_path)

    bronze_path = bronze_dir / "bronze_reviews.csv"
    silver_path = silver_dir / "silver_reviews.csv"
    gold_path = gold_dir / "gold_reviews.csv"
    summary: Dict[str, Any] = {"run_id": run_id, "stages": {}}

    # Stage 1: Ingestion
    t0 = datetime.now(timezone.utc)
    rec_in = _count_dir_csv_rows(raw_dir)
    try:
        ing_res = _call_supported(
            run_ingestion,
            input_dir=str(raw_dir),
            config_path=config_path,
            batch_size=batch_size,
        )
        rec_out = _count_csv_rows(bronze_path) if bronze_path.exists() else _count_dir_csv_rows(bronze_dir)
        record_stage_telemetry(run_id, 1, "ingestion", t0, datetime.now(timezone.utc), rec_in, rec_out, "SUCCESS", log_dir)
        summary["stages"]["ingestion"] = {"status": "SUCCESS", "result": ing_res, "records_out": rec_out}
    except Exception as exc:
        record_stage_telemetry(run_id, 1, "ingestion", t0, datetime.now(timezone.utc), rec_in, 0, "FAILED", log_dir)
        logger.exception("Stage 1 (ingestion) failed: %s", exc)
        raise

    # Stage 2: Cleaning
    t0 = datetime.now(timezone.utc)
    rec_in = _count_csv_rows(bronze_path) if bronze_path.exists() else _count_dir_csv_rows(bronze_dir)
    try:
        clean_res = _call_supported(run_cleaning, config_path=config_path)
        rec_out = len(clean_res) if isinstance(clean_res, pd.DataFrame) else _count_csv_rows(silver_path)
        record_stage_telemetry(run_id, 2, "cleaning", t0, datetime.now(timezone.utc), rec_in, rec_out, "SUCCESS", log_dir)
        summary["stages"]["cleaning"] = {"status": "SUCCESS", "records_out": rec_out}
    except Exception as exc:
        record_stage_telemetry(run_id, 2, "cleaning", t0, datetime.now(timezone.utc), rec_in, 0, "FAILED", log_dir)
        logger.exception("Stage 2 (cleaning) failed: %s", exc)
        raise

    # Stage 3: AI Sentiment Analysis
    t0 = datetime.now(timezone.utc)
    rec_in = _count_csv_rows(silver_path)
    if skip_ai:
        logger.info("Stage 3 (sentiment_analysis) skipped via --skip-ai.")
        record_stage_telemetry(run_id, 3, "sentiment_analysis", t0, datetime.now(timezone.utc), rec_in, 0, "SKIPPED", log_dir)
        summary["stages"]["sentiment_analysis"] = {"status": "SKIPPED"}
    else:
        try:
            ai_df = run_sentiment_analysis(limit=limit, config_path=config_path)
            rec_out = len(ai_df) if isinstance(ai_df, pd.DataFrame) else _count_csv_rows(gold_path)
            record_stage_telemetry(run_id, 3, "sentiment_analysis", t0, datetime.now(timezone.utc), rec_in, rec_out, "SUCCESS", log_dir)
            summary["stages"]["sentiment_analysis"] = {"status": "SUCCESS", "newly_enriched": rec_out}
        except Exception as exc:
            record_stage_telemetry(run_id, 3, "sentiment_analysis", t0, datetime.now(timezone.utc), rec_in, 0, "FAILED", log_dir)
            logger.exception("Stage 3 (sentiment_analysis) failed: %s", exc)
            raise

    # Stage 4: Warehouse Star Schema Transformation (+ optional Gold summaries)
    t0 = datetime.now(timezone.utc)
    gold_ready = gold_path.exists() and gold_path.stat().st_size > 0 and _count_csv_rows(gold_path) > 0
    if not gold_ready and not (allow_silver_fallback and _count_csv_rows(silver_path) > 0):
        logger.warning(
            "Stage 4 (warehouse_transformation) skipped: gold_reviews.csv is missing/empty (pass --allow-silver-fallback to override)."
        )
        record_stage_telemetry(run_id, 4, "warehouse_transformation", t0, datetime.now(timezone.utc), 0, 0, "SKIPPED", log_dir)
        summary["stages"]["warehouse_transformation"] = {"status": "SKIPPED"}
        wh_ready = False
    else:
        try:
            if gold_ready:
                rec_in = _count_csv_rows(gold_path)
                wh_res = run_warehouse_transformation(config_path=config_path)
                if callable(build_gold_summaries):
                    _call_supported(build_gold_summaries, enriched_path=str(gold_path), config=cfg)
            else:
                rec_in = _count_csv_rows(silver_path)
                wh_res = _run_silver_fallback_warehouse(cfg, silver_path, warehouse_dir, logger)
            rec_out = len(wh_res["fact"]) if isinstance(wh_res, dict) and "fact" in wh_res else 0
            record_stage_telemetry(run_id, 4, "warehouse_transformation", t0, datetime.now(timezone.utc), rec_in, rec_out, "SUCCESS", log_dir)
            summary["stages"]["warehouse_transformation"] = {"status": "SUCCESS", "fact_rows": rec_out}
            wh_ready = rec_out > 0
        except Exception as exc:
            record_stage_telemetry(run_id, 4, "warehouse_transformation", t0, datetime.now(timezone.utc), rec_in, 0, "FAILED", log_dir)
            logger.exception("Stage 4 (warehouse_transformation) failed: %s", exc)
            raise

    # Stage 5: Azure SQL Warehouse Load
    t0 = datetime.now(timezone.utc)
    fact_csv = warehouse_dir / "fact_customer_feedback.csv"
    rec_in = _count_csv_rows(fact_csv)
    if skip_db or not wh_ready:
        reason = "--skip-db" if skip_db else "warehouse not ready"
        logger.info("Stage 5 (azure_sql_load) skipped (%s).", reason)
        record_stage_telemetry(run_id, 5, "azure_sql_load", t0, datetime.now(timezone.utc), rec_in, 0, "SKIPPED", log_dir)
        summary["stages"]["azure_sql_load"] = {"status": "SKIPPED", "reason": reason}
    else:
        try:
            load_counts = load_warehouse_to_sql(config_path=config_path, warehouse_dir=warehouse_dir)
            rec_out = int(load_counts.get("fact", 0))
            record_stage_telemetry(run_id, 5, "azure_sql_load", t0, datetime.now(timezone.utc), rec_in, rec_out, "SUCCESS", log_dir)
            summary["stages"]["azure_sql_load"] = {"status": "SUCCESS", "counts": load_counts}
        except Exception as exc:
            record_stage_telemetry(run_id, 5, "azure_sql_load", t0, datetime.now(timezone.utc), rec_in, 0, "FAILED", log_dir)
            logger.exception("Stage 5 (azure_sql_load) failed: %s", exc)
            raise

    # Stage 6: Monitoring Telemetry Snapshot (+ optional Azure SQL upload)
    if monitor:
        runs_df = collect_stage_telemetry(log_dir=log_dir)
        errors_df = analyze_data_quality_errors(failed_dir=str(failed_dir), log_dir=log_dir)
        tp_df = build_hourly_throughput(config_path=config_path)
        mon_info: Dict[str, Any] = {
            "runs_rows": len(runs_df),
            "errors_rows": len(errors_df),
            "throughput_rows": len(tp_df),
        }
        if not skip_db:
            mon_info["uploaded"] = upload_monitoring_to_azure_sql(
                runs_df=runs_df,
                errors_df=errors_df,
                throughput_df=tp_df,
                config_path=config_path,
            )
        summary["monitoring"] = mon_info
        logger.info("Monitoring summary: %s", mon_info)

    logger.info("Pipeline completed successfully: run_id=%s", run_id)
    return summary


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run AI Customer Feedback Data Pipeline")
    parser.add_argument("--config", default="config/config.yaml", help="Path to YAML pipeline config")
    parser.add_argument("--batch-size", type=int, default=None, help="Optional ingestion batch size override")
    parser.add_argument("--limit", type=int, default=None, help="Max pending rows to score in sentiment stage")
    parser.add_argument("--skip-ai", action="store_true", help="Skip Hugging Face sentiment inference stage")
    parser.add_argument("--skip-db", action="store_true", help="Skip Azure SQL warehouse/monitoring upload")
    parser.add_argument("--allow-silver-fallback", action="store_true", help="Allow building Star Schema from Silver in an isolated temp dir when Gold is absent")
    parser.add_argument("--monitor", action="store_true", help="Collect monitoring metrics and upload when DB is enabled")
    return parser


def main() -> None:
    args = _build_parser().parse_args()
    run_pipeline(
        config_path=args.config,
        batch_size=args.batch_size,
        limit=args.limit,
        skip_ai=args.skip_ai,
        skip_db=args.skip_db,
        allow_silver_fallback=args.allow_silver_fallback,
        monitor=args.monitor,
    )


if __name__ == "__main__":
    main()