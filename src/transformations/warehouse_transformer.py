import os
from datetime import datetime, timezone
import pandas as pd
import yaml
from src.utils.logger import get_logger

logger = get_logger("warehouse_transformer")


def truncate_utf16(val, max_bytes: int = 500):
    if val is None or pd.isna(val) or isinstance(val, float):
        return None
    txt = str(val).strip()
    if not txt:
        return None
    return txt.encode("utf-16-le")[:max_bytes].decode("utf-16-le", errors="ignore")


def load_config(config_path: str = "config/config.yaml") -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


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


def run_warehouse_transformation(config_path: str = "config/config.yaml") -> dict:
    config = load_config(config_path)
    paths = config["paths"]
    gold_dir = paths["gold_dir"]
    silver_dir = paths["silver_dir"]
    os.makedirs(gold_dir, exist_ok=True)

    gold_input = os.path.join(gold_dir, "gold_reviews.csv")
    silver_input = os.path.join(silver_dir, "silver_reviews.csv")

    if os.path.exists(gold_input):
        logger.info(f"Reading AI-enriched Gold dataset: {gold_input}")
        df = pd.read_csv(gold_input, dtype=str)
    elif os.path.exists(silver_input):
        logger.warning("gold_reviews.csv not found yet. Running in fallback mode using silver_reviews.csv...")
        df = pd.read_csv(silver_input, dtype=str)
        for col, default_val in [
            ("sentiment", "NEUTRAL"),
            ("confidence", "0.0"),
            ("ai_rating", "3"),
            ("issue_type", "Unclassified"),
        ]:
            if col not in df.columns:
                df[col] = default_val
    else:
        raise FileNotFoundError("Neither gold_reviews.csv nor silver_reviews.csv was found.")

    logger.info(f"Building Star Schema v3.1 tables from {len(df):,} records...")

    dim_product = build_dim_product(df)
    dim_date = build_dim_date(df)

    df = df.merge(dim_product[["product_id", "product_key"]], on="product_id", how="left")
    df["date_key"] = pd.to_datetime(df["review_date"], errors="coerce").dt.strftime("%Y%m%d").astype("Int64")
    df["rating"] = pd.to_numeric(df["rating"], errors="coerce").astype("Int64")
    df["ai_rating"] = pd.to_numeric(df.get("ai_rating", 3), errors="coerce").fillna(3).clip(1, 5).astype(int)
    df["confidence"] = pd.to_numeric(df.get("confidence", 0.0), errors="coerce").fillna(0.0).round(4)
    df["has_original_date"] = pd.to_numeric(df.get("has_original_date", 1), errors="coerce").fillna(1).astype(int)

    if "_processed_at" not in df.columns:
        df["_processed_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    fact_df = pd.DataFrame({
        "feedback_key": range(1, len(df) + 1),
        "review_id": df["review_id"],
        "product_key": df["product_key"],
        "date_key": df["date_key"],
        "has_original_date": df["has_original_date"],
        "review_title": df["review_title"].apply(lambda x: truncate_utf16(x, 290)) if "review_title" in df.columns else None,
        "language": df.get("language", "en").fillna("en"),
        "rating": df["rating"],
        "ai_rating": df["ai_rating"],
        "sentiment": df["sentiment"],
        "confidence": df["confidence"],
        "issue_type": df["issue_type"].fillna("General Feedback").apply(lambda x: truncate_utf16(x, 290)),
        "source": df["source"],
        "_processed_at": df["_processed_at"],
    })

    warehouse_dir = os.path.join(gold_dir, "warehouse_tables")
    os.makedirs(warehouse_dir, exist_ok=True)
    dim_product.to_csv(os.path.join(warehouse_dir, "dim_product.csv"), index=False, encoding="utf-8-sig")
    dim_date.to_csv(os.path.join(warehouse_dir, "dim_date.csv"), index=False, encoding="utf-8-sig")
    fact_df.to_csv(os.path.join(warehouse_dir, "fact_customer_feedback.csv"), index=False, encoding="utf-8-sig")

    logger.info(
        f"Star Schema v3.1 built: Dim_Product={len(dim_product):,}, Dim_Date={len(dim_date):,}, Fact={len(fact_df):,}"
    )
    return {"dim_product": dim_product, "dim_date": dim_date, "fact": fact_df}


if __name__ == "__main__":
    run_warehouse_transformation()
