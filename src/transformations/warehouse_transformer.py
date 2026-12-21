"""Star Schema Warehouse Transformation stage (Gold CSV -> Dim/Fact CSVs).

Outputs inside `warehouse_dir` (defaults to `<gold_dir>/warehouse_tables`):
- dim_product.csv
- dim_date.csv
- fact_customer_feedback.csv
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any, Dict, Optional

import pandas as pd

from src.utils.common import load_config, truncate_utf16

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

try:
    from src.utils.common import atomic_write_csv
except ImportError:  # pragma: no cover
    def atomic_write_csv(df: pd.DataFrame, path: str | Path, index: bool = False, encoding: str = "utf-8-sig") -> None:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = target.with_suffix(target.suffix + ".tmp")
        df.to_csv(tmp_path, index=index, encoding=encoding)
        os.replace(tmp_path, target)


DIM_PRODUCT_COLS = ["product_key", "product_id", "product_name", "category"]
DIM_DATE_COLS = [
    "date_key",
    "full_date",
    "year",
    "quarter",
    "month",
    "month_name",
    "day",
    "day_name",
    "day_of_week",
    "is_weekend",
]
FACT_COLS = [
    "review_id",
    "product_key",
    "date_key",
    "review_title",
    "review_text",
    "language",
    "rating",
    "ai_rating",
    "sentiment",
    "confidence",
    "issue_type",
    "source",
    "has_original_date",
]

VALID_SENTIMENTS = {"POSITIVE", "NEUTRAL", "NEGATIVE"}


def _safe_truncate(value: Any, max_bytes: int, default: str = "") -> str:
    try:
        res = truncate_utf16(value, max_bytes)
    except TypeError:
        res = "" if value is None else str(value)[: max_bytes // 2]
    if res is None:
        return default
    out = str(res)
    return out if out and out.lower() != "nan" else default


def _to_binary_flag(series: pd.Series) -> pd.Series:
    norm = series.fillna("0").astype(str).str.strip().str.lower()
    return norm.isin({"1", "true", "yes", "y", "1.0"}).astype("int64")


def _parse_dates_uniform(series: pd.Series) -> pd.Series:
    parsed = pd.to_datetime(series, format="mixed", utc=True, errors="coerce")
    return parsed.dt.tz_convert(None)


def build_dim_product(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty or "product_id" not in df.columns:
        return pd.DataFrame(columns=DIM_PRODUCT_COLS)

    work = pd.DataFrame()
    work["product_id"] = df["product_id"].fillna("").astype(str).str.strip()
    work["product_name"] = (
        df["product_name"].fillna("").astype(str).str.strip()
        if "product_name" in df.columns
        else ""
    )
    work["category"] = (
        df["category"].fillna("").astype(str).str.strip()
        if "category" in df.columns
        else ""
    )
    work = work[work["product_id"] != ""].copy()
    if work.empty:
        return pd.DataFrame(columns=DIM_PRODUCT_COLS)

    work["_has_real_name"] = (
        (work["product_name"] != "")
        & (~work["product_name"].str.startswith("Product_"))
        & (work["product_name"].str.lower() != "nan")
    ).astype(int)
    work["_has_real_cat"] = (
        (work["category"] != "")
        & (~work["category"].str.lower().isin({"unknown", "uncategorized", "nan", "none"}))
    ).astype(int)

    work = work.sort_values(
        by=["product_id", "_has_real_name", "_has_real_cat"],
        ascending=[True, False, False],
        kind="mergesort",
    )
    dedup = work.drop_duplicates(subset=["product_id"], keep="first").reset_index(drop=True)

    dedup["product_id"] = dedup["product_id"].apply(lambda x: _safe_truncate(x, 200, ""))
    dedup["product_name"] = [
        _safe_truncate(name, 500, f"Product_{pid}") if (name and name.lower() != "nan") else f"Product_{pid}"
        for pid, name in zip(dedup["product_id"].tolist(), dedup["product_name"].tolist())
    ]
    dedup["category"] = dedup["category"].apply(
        lambda c: _safe_truncate(c, 200, "Uncategorized")
        if (c and c.lower() not in {"nan", "none", ""})
        else "Uncategorized"
    )
    dedup["product_key"] = range(1, len(dedup) + 1)
    return dedup[DIM_PRODUCT_COLS]


def build_dim_date(date_series: pd.Series) -> pd.DataFrame:
    if date_series is None or len(date_series) == 0:
        return pd.DataFrame(columns=DIM_DATE_COLS)

    parsed = _parse_dates_uniform(date_series).dropna()
    if parsed.empty:
        return pd.DataFrame(columns=DIM_DATE_COLS)

    unique_ts = pd.Series(pd.DatetimeIndex(sorted(parsed.dt.normalize().unique())))
    dim = pd.DataFrame()
    dim["date_key"] = unique_ts.dt.strftime("%Y%m%d").astype("int64")
    dim["full_date"] = unique_ts.dt.strftime("%Y-%m-%d")
    dim["year"] = unique_ts.dt.year.astype("int64")
    dim["quarter"] = unique_ts.dt.quarter.astype("int64")
    dim["month"] = unique_ts.dt.month.astype("int64")
    dim["month_name"] = unique_ts.dt.month_name()
    dim["day"] = unique_ts.dt.day.astype("int64")
    dim["day_name"] = unique_ts.dt.day_name()
    dim["day_of_week"] = (unique_ts.dt.dayofweek + 1).astype("int64")  # 1=Mon .. 7=Sun
    dim["is_weekend"] = (unique_ts.dt.dayofweek >= 5).astype("int64")   # Sat/Sun=1
    return dim[DIM_DATE_COLS]


def run_warehouse_transformation(config_path: str = "config/config.yaml") -> Dict[str, pd.DataFrame]:
    cfg = load_config(config_path)
    paths = cfg.get("paths", {})
    gold_dir = Path(paths.get("gold_dir", "data/gold"))
    warehouse_dir = Path(paths.get("warehouse_dir") or (gold_dir / "warehouse_tables"))
    logs_dir = paths.get("logs_dir", "logs")
    logger = setup_logger("warehouse", logs_dir)

    gold_path = gold_dir / "gold_reviews.csv"
    empty_result = {
        "dim_product": pd.DataFrame(columns=DIM_PRODUCT_COLS),
        "dim_date": pd.DataFrame(columns=DIM_DATE_COLS),
        "fact": pd.DataFrame(columns=FACT_COLS),
    }

    if not gold_path.exists() or gold_path.stat().st_size == 0:
        logger.warning("Gold file not found or empty: %s", gold_path)
        return empty_result

    gold_df = pd.read_csv(gold_path, dtype=str, encoding="utf-8-sig")
    if gold_df.empty:
        logger.warning("Gold file contains 0 rows: %s", gold_path)
        return empty_result

    required_cols = {"review_id", "product_id"}
    missing = required_cols - set(gold_df.columns)
    if missing:
        raise ValueError(f"Missing required columns in {gold_path}: {sorted(missing)}")

    for col, default in [
        ("product_name", ""),
        ("category", "Uncategorized"),
        ("review_title", ""),
        ("review_text", ""),
        ("language", "unknown"),
        ("rating", None),
        ("ai_rating", "3"),
        ("sentiment", "NEUTRAL"),
        ("confidence", "0.0"),
        ("issue_type", "General"),
        ("source", "unknown"),
        ("review_date", ""),
        ("has_original_date", "0"),
    ]:
        if col not in gold_df.columns:
            gold_df[col] = default

    gold_df["review_id"] = gold_df["review_id"].fillna("").astype(str).str.strip()
    gold_df["product_id"] = gold_df["product_id"].fillna("").astype(str).str.strip()
    gold_df = gold_df[(gold_df["review_id"] != "") & (gold_df["product_id"] != "")].copy()
    before_dedup = len(gold_df)
    gold_df = gold_df.drop_duplicates(subset=["review_id"], keep="last").reset_index(drop=True)
    if before_dedup != len(gold_df):
        logger.info("Deduplicated gold rows by review_id: %d -> %d", before_dedup, len(gold_df))

    dim_product = build_dim_product(gold_df)
    dim_date = build_dim_date(gold_df["review_date"])

    product_key_map = dict(zip(dim_product["product_id"].tolist(), dim_product["product_key"].tolist()))
    parsed_dates = _parse_dates_uniform(gold_df["review_date"])

    fact = pd.DataFrame()
    fact["review_id"] = gold_df["review_id"].apply(lambda x: _safe_truncate(x, 200, ""))
    fact["product_key"] = gold_df["product_id"].map(product_key_map)
    fact["date_key"] = parsed_dates.dt.strftime("%Y%m%d")

    valid_keys_mask = fact["product_key"].notna() & fact["date_key"].notna() & (fact["review_id"] != "")
    dropped_invalid_keys = int((~valid_keys_mask).sum())
    if dropped_invalid_keys > 0:
        logger.warning("Dropping %d row(s) with invalid/missing product_key or date_key", dropped_invalid_keys)

    valid_idx = fact.index[valid_keys_mask]
    fact = fact.loc[valid_idx].copy()
    src = gold_df.loc[valid_idx]

    fact["product_key"] = fact["product_key"].astype("int64")
    fact["date_key"] = fact["date_key"].astype("int64")
    fact["review_title"] = src["review_title"].apply(lambda x: _safe_truncate(x, 500, ""))
    fact["review_text"] = src["review_text"].apply(lambda x: _safe_truncate(x, 4000, ""))
    fact["language"] = src["language"].fillna("unknown").astype(str).str.strip().str.lower().apply(
        lambda x: _safe_truncate(x, 20, "unknown")
    )
    fact["rating"] = pd.to_numeric(src["rating"], errors="coerce").round().clip(1, 5).astype("Int64")

    sentiment_norm = src["sentiment"].fillna("NEUTRAL").astype(str).str.strip().str.upper()
    sentiment_norm = sentiment_norm.where(sentiment_norm.isin(VALID_SENTIMENTS), "NEUTRAL")
    fact["sentiment"] = sentiment_norm

    fact["ai_rating"] = pd.to_numeric(src["ai_rating"], errors="coerce").fillna(3).round().clip(1, 5).astype("int64")
    fact["confidence"] = pd.to_numeric(src["confidence"], errors="coerce").fillna(0.0).clip(0.0, 1.0).round(4)
    fact["issue_type"] = src["issue_type"].apply(lambda x: _safe_truncate(x, 100, "General"))
    fact["source"] = src["source"].apply(lambda x: _safe_truncate(x, 100, "unknown"))
    fact["has_original_date"] = _to_binary_flag(src["has_original_date"])
    fact = fact[FACT_COLS].reset_index(drop=True)

    warehouse_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_csv(dim_product, warehouse_dir / "dim_product.csv", index=False, encoding="utf-8-sig")
    atomic_write_csv(dim_date, warehouse_dir / "dim_date.csv", index=False, encoding="utf-8-sig")
    atomic_write_csv(fact, warehouse_dir / "fact_customer_feedback.csv", index=False, encoding="utf-8-sig")

    logger.info(
        "Warehouse tables written -> dim_product=%d | dim_date=%d | fact=%d (dropped_invalid_keys=%d)",
        len(dim_product),
        len(dim_date),
        len(fact),
        dropped_invalid_keys,
    )
    return {
        "dim_product": dim_product,
        "dim_date": dim_date,
        "fact": fact,
    }


if __name__ == "__main__":
    run_warehouse_transformation()
