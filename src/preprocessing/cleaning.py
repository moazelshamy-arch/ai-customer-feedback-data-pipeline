import html, os, re
from datetime import datetime, timezone
import pandas as pd
import yaml
from src.utils.logger import get_logger

logger = get_logger("cleaning")

HTML_TAG_PATTERN = re.compile(r"<[^>]+>")
URL_PATTERN = re.compile(r"https?://\S+|www\.\S+", flags=re.IGNORECASE)
WHITESPACE_PATTERN = re.compile(r"\s+")
ARABIC_CHAR_PATTERN = re.compile(r"[\u0600-\u06FF]")


def load_config(config_path: str = "config/config.yaml") -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def clean_text_in_place(series: pd.Series) -> pd.Series:
    s = series.fillna("").apply(html.unescape)
    s = s.str.replace(HTML_TAG_PATTERN, " ", regex=True)
    s = s.str.replace(URL_PATTERN, " ", regex=True)
    return s.str.replace(WHITESPACE_PATTERN, " ", regex=True).str.strip()


def normalize_language(df: pd.DataFrame) -> pd.Series:
    lang_map = {"en": "en", "eng": "en", "english": "en", "ar": "ar", "ara": "ar", "arabic": "ar"}
    normalized = df["language"].fillna("").str.strip().str.lower().map(lang_map) if "language" in df.columns else pd.Series([pd.NA] * len(df), index=df.index)
    missing_mask = normalized.isna()
    if missing_mask.any():
        has_arabic = df.loc[missing_mask, "review_text"].str.contains(ARABIC_CHAR_PATTERN, regex=True)
        normalized.loc[missing_mask] = has_arabic.map({True: "ar", False: "en"})
    return normalized


def run_cleaning(config_path: str = "config/config.yaml") -> pd.DataFrame:
    config = load_config(config_path)
    paths, min_len = config["paths"], config["schema_defaults"]["min_text_length"]

    df = pd.read_csv(os.path.join(paths["bronze_dir"], "bronze_reviews.csv"), dtype=str)
    initial_count = len(df)

    df["review_text"] = clean_text_in_place(df["review_text"])
    df["review_title"] = clean_text_in_place(df["review_title"]).replace("", pd.NA) if "review_title" in df.columns else pd.NA

    df["failure_reason"] = ""
    invalid_cleaned = df["review_text"].str.len() < min_len
    df.loc[invalid_cleaned, "failure_reason"] += f"text_length_lt_{min_len}; "
    df.loc[(~invalid_cleaned) & df.duplicated(subset=["product_id", "review_text"], keep="first"), "failure_reason"] += "duplicate_review_content; "

    df["language"] = normalize_language(df)
    df.loc[~df["language"].isin(["en", "ar"]), "failure_reason"] += "unsupported_language; "

    failed_df = df[df["failure_reason"] != ""].copy()
    valid_df = df[df["failure_reason"] == ""].drop(columns=["failure_reason"]).copy()

    fallback_dates = pd.to_datetime(valid_df["_ingested_at"], errors="coerce").dt.strftime("%Y-%m-%d")
    if "review_date" in valid_df.columns:
        parsed_dates = pd.to_datetime(valid_df["review_date"], errors="coerce").dt.strftime("%Y-%m-%d")
        valid_df["has_original_date"] = parsed_dates.notna().astype(int)
        valid_df["review_date"] = parsed_dates.fillna(fallback_dates)
    else:
        valid_df["has_original_date"] = 0
        valid_df["review_date"] = fallback_dates

    valid_df["_cleaned_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    silver_cols = [
        "review_id", "product_id", "product_name", "category",
        "review_title", "review_text", "language", "rating",
        "review_date", "has_original_date", "source", "_ingested_at", "_cleaned_at"
    ]
    valid_df = valid_df[silver_cols]

    os.makedirs(paths["silver_dir"], exist_ok=True)
    valid_df.to_csv(os.path.join(paths["silver_dir"], "silver_reviews.csv"), index=False, encoding="utf-8-sig")
    if not failed_df.empty:
        os.makedirs(paths["failed_dir"], exist_ok=True)
        failed_df.to_csv(os.path.join(paths["failed_dir"], "failed_cleaning.csv"), index=False, encoding="utf-8-sig")

    logger.info(f"Cleaning completed: {initial_count:,} bronze | {len(valid_df):,} silver | {len(failed_df):,} dropped")
    return valid_df

if __name__ == "__main__":
    run_cleaning()
