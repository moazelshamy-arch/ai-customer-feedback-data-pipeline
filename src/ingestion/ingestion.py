import gc
import glob
import hashlib
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion")

ALLOWED_SOURCES = {
    "Amazon_Scraped",
    "Synthetic_Generated",
    "API",
    "Kaggle",
    "Manual_Upload",
}

PRODUCT_ID_ALIASES = ["product_id", "asin", "item_id", "parent_asin", "sku", "id"]
PRODUCT_NAME_ALIASES = ["product_name", "item_name", "name", "product_title", "product"]
REVIEW_TITLE_ALIASES = ["review_title", "title", "summary", "headline", "review_headline"]
REVIEW_TEXT_ALIASES = ["review_text", "text", "review", "body", "comment", "content", "reviews"]
RATING_ALIASES = ["rating", "stars", "score", "overall", "star_rating"]
LANGUAGE_ALIASES = ["language", "lang", "locale"]
DATE_ALIASES = ["review_date", "date", "timestamp", "time", "created_at", "reviewtime"]
REVIEW_ID_ALIASES = ["review_id", "id", "reviewer_id", "feedback_id"]


def load_config(config_path: str = "config/config.yaml") -> dict[str, Any]:
    defaults: dict[str, Any] = {
        "paths": {
            "raw_dir": "data/raw",
            "bronze_dir": "data/bronze",
            "failed_dir": "data/failed",
            "state_dir": "data/state",
        },
        "schema_defaults": {
            "category": "Fashion",
            "default_source": "Amazon_Scraped",
            "min_text_length": 5,
        },
        "pipeline": {
            "batch_size": 100,
            "loop_demo": True,
        },
    }
    if os.path.exists(config_path):
        with open(config_path, "r", encoding="utf-8") as f:
            loaded = yaml.safe_load(f) or {}
        for section, values in loaded.items():
            if isinstance(values, dict) and section in defaults:
                defaults[section].update(values)
            else:
                defaults[section] = values
    return defaults


def is_valid_product_name(pn: Any, rt: Any = None, rx: Any = None) -> bool:
    if pn is None or pd.isna(pn):
        return False
    s = str(pn).strip()
    if len(s) < 2 or s.lower() in {"nan", "none", "null", "n/a", "unknown", ""}:
        return False
    if rt is not None and not pd.isna(rt) and s == str(rt).strip():
        return False
    if rx is not None and not pd.isna(rx) and s == str(rx).strip():
        return False
    return True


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


def standardize_columns(df: pd.DataFrame, is_catalog_file: bool = False) -> pd.DataFrame:
    df = df.copy()
    df.columns = [c.strip() for c in df.columns]
    return df.rename(columns=build_rename_map(list(df.columns), is_catalog_file=is_catalog_file))


def infer_source(filename: str, default_source: str) -> str:
    name = filename.lower()
    if "fashion_reviews" in name or "synthetic" in name:
        return "Synthetic_Generated"
    if "amazon" in name:
        return "Amazon_Scraped"
    if "api" in name:
        return "API"
    return default_source


def make_hash_product_id(name: str) -> str:
    return f"PROD_{hashlib.md5(name.strip().lower().encode('utf-8')).hexdigest()[:10].upper()}"

def _load_state(state_path: str) -> dict[str, Any]:
    if os.path.exists(state_path):
        try:
            with open(state_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"file_idx": 0, "row_offset": 0, "batch_num": 0}


def _save_state(state_path: str, state: dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(state_path), exist_ok=True)
    with open(state_path, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)


def _read_micro_batch(
    review_files: list[tuple[int, str, str]],
    batch_size: int,
    state_path: str,
    loop_demo: bool = True,
) -> list[tuple[int, str, int, pd.DataFrame]]:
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

    if file_pos >= len(review_files):
        if loop_demo:
            file_pos, row_offset = 0, 0
        else:
            return []

    collected: list[tuple[int, str, int, pd.DataFrame]] = []
    remaining = batch_size

    while remaining > 0 and file_pos < len(review_files):
        f_idx, f_path, f_name = review_files[file_pos]
        skip = range(1, row_offset + 1) if row_offset > 0 else None
        df_slice = pd.read_csv(
            f_path,
            dtype=str,
            skiprows=skip,
            nrows=remaining,
            low_memory=False,
        )

        if df_slice.empty:
            file_pos += 1
            row_offset = 0
            if file_pos >= len(review_files) and loop_demo:
                file_pos = 0
                break
            continue

        collected.append((f_idx, f_name, row_offset, df_slice))
        read_count = len(df_slice)
        row_offset += read_count
        remaining -= read_count

        if read_count < (remaining + read_count):
            file_pos += 1
            row_offset = 0
            if file_pos >= len(review_files) and loop_demo:
                file_pos = 0
                break

    _save_state(
        state_path,
        {
            "file_idx": file_pos,
            "row_offset": row_offset,
            "batch_num": batch_num,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    return collected


def _lookup_catalog_names(catalog_files: list[str], needed_pids: set[str]) -> dict[str, str]:
    if not catalog_files or not needed_pids:
        return {}

    found: dict[str, str] = {}
    remaining_pids = set(needed_pids)

    for f_path in catalog_files:
        if not remaining_pids:
            break
        header_cols = [c.strip() for c in pd.read_csv(f_path, nrows=0).columns]
        rmap = build_rename_map(header_cols, is_catalog_file=True)
        inv_map = {v: k for k, v in rmap.items()}
        pid_orig = inv_map.get("product_id", "product_id" if "product_id" in header_cols else None)
        pname_orig = inv_map.get("product_name", "product_name" if "product_name" in header_cols else None)

        if not pid_orig or not pname_orig:
            continue

        for chunk in pd.read_csv(
            f_path,
            usecols=[pid_orig, pname_orig],
            dtype=str,
            chunksize=100_000,
            low_memory=False,
        ):
            chunk = chunk.rename(columns={pid_orig: "product_id", pname_orig: "product_name"})
            chunk["product_id"] = chunk["product_id"].fillna("").str.strip()
            matched = chunk[chunk["product_id"].isin(remaining_pids)]
            for pid, pname in zip(matched["product_id"], matched["product_name"]):
                if pid in remaining_pids and is_valid_product_name(pname):
                    found[pid] = str(pname).strip()
                    remaining_pids.remove(pid)
            del chunk, matched
            if not remaining_pids:
                break
        gc.collect()

    return found

def run_ingestion(
    input_dir: str | None = None,
    config_path: str = "config/config.yaml",
    batch_size: int | None = None,
) -> dict[str, int]:
    config = load_config(config_path)
    paths = config["paths"]
    defaults = config["schema_defaults"]
    pipeline_cfg = config.get("pipeline", {})

    effective_batch_size = (
        batch_size
        if batch_size is not None
        else int(os.getenv("PIPELINE_BATCH_SIZE", pipeline_cfg.get("batch_size", 100)))
    )
    loop_demo = bool(pipeline_cfg.get("loop_demo", True))

    csv_files = sorted(glob.glob(os.path.join(input_dir or paths["raw_dir"], "*.csv")))
    if not csv_files:
        raise FileNotFoundError("No CSV files found in raw directory.")

    catalog_files: list[str] = []
    review_files: list[tuple[int, str, str]] = []

    for file_idx, file_path in enumerate(csv_files, start=1):
        header_cols = [c.strip() for c in pd.read_csv(file_path, nrows=0).columns]
        has_review_col = any(a in {c.lower() for c in header_cols} for a in REVIEW_TEXT_ALIASES)
        if has_review_col:
            review_files.append((file_idx, file_path, os.path.basename(file_path)))
        else:
            catalog_files.append(file_path)

    if not review_files:
        raise ValueError("No review CSV files containing review text columns were found.")

    state_path = os.path.join(paths.get("state_dir", "data/state"), "ingestion_state.json")
    micro_batches = _read_micro_batch(review_files, effective_batch_size, state_path, loop_demo=loop_demo)

    os.makedirs(paths["bronze_dir"], exist_ok=True)
    os.makedirs(paths["failed_dir"], exist_ok=True)
    bronze_path = os.path.join(paths["bronze_dir"], "bronze_reviews.csv")
    failed_path = os.path.join(paths["failed_dir"], "failed_ingestion.csv")

    for p in (bronze_path, failed_path):
        if os.path.exists(p):
            os.remove(p)

    bronze_cols = [
        "review_id", "product_id", "product_name", "category",
        "review_title", "review_text", "rating", "source",
        "_ingested_at", "review_date", "language",
    ]
    failed_cols = bronze_cols + ["failure_reason"]
    ingested_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    min_len = int(defaults.get("min_text_length", 5))
    allowed_sources = ALLOWED_SOURCES | {defaults["default_source"]}

    total_rows = valid_rows = failed_rows = 0
    wrote_bronze = wrote_failed = False

    for file_idx, file_name, row_offset, raw_chunk in micro_batches:
        inferred = infer_source(file_name, defaults["default_source"])
        temp_df = standardize_columns(raw_chunk, is_catalog_file=False)
        n_chunk = len(temp_df)
        total_rows += n_chunk

        if "source" not in temp_df.columns:
            temp_df["source"] = inferred
        else:
            temp_df["source"] = temp_df["source"].fillna(inferred).replace("", inferred)

        if "review_id" not in temp_df.columns:
            temp_df["review_id"] = [
                f"REV_F{file_idx}_{i:07d}" for i in range(row_offset + 1, row_offset + n_chunk + 1)
            ]

        if "review_title" not in temp_df.columns:
            temp_df["review_title"] = pd.NA
        else:
            s_title = temp_df["review_title"].astype("string").str.split("|||", regex=False).str[0].str.strip()
            temp_df["review_title"] = s_title.replace("", pd.NA)

        if "product_name" not in temp_df.columns:
            temp_df["product_name"] = pd.NA

        if "product_id" in temp_df.columns:
            missing_pname = temp_df["product_name"].isna() | (temp_df["product_name"].astype(str).str.strip().str.len() < 2)
            if missing_pname.any() and catalog_files:
                needed_pids = set(temp_df.loc[missing_pname, "product_id"].dropna().astype(str).str.strip()) - {""}
                product_catalog = _lookup_catalog_names(catalog_files, needed_pids)
                if product_catalog:
                    temp_df.loc[missing_pname, "product_name"] = (
                        temp_df.loc[missing_pname, "product_id"].astype(str).str.strip().map(product_catalog)
                    )
            still_missing = temp_df["product_name"].isna() | (temp_df["product_name"].astype(str).str.strip().str.len() < 2)
            if still_missing.any():
                temp_df.loc[still_missing, "product_name"] = (
                    "Product_" + temp_df.loc[still_missing, "product_id"].astype(str).str.strip()
                )
        else:
            temp_df["product_id"] = temp_df["product_name"].apply(
                lambda x: make_hash_product_id(str(x)) if is_valid_product_name(x) else pd.NA
            )

        if "review_date" in temp_df.columns:
            numeric_ts = pd.to_numeric(temp_df["review_date"], errors="coerce")
            ms_mask = numeric_ts > 1e11
            sec_mask = (numeric_ts > 1e8) & (numeric_ts <= 1e11)
            if ms_mask.any():
                temp_df.loc[ms_mask, "review_date"] = pd.to_datetime(numeric_ts[ms_mask], unit="ms", utc=True).dt.strftime("%Y-%m-%d")
            if sec_mask.any():
                temp_df.loc[sec_mask, "review_date"] = pd.to_datetime(numeric_ts[sec_mask], unit="s", utc=True).dt.strftime("%Y-%m-%d")

        for col in ("rating", "review_date", "language"):
            if col not in temp_df.columns:
                temp_df[col] = pd.NA

        temp_df["category"] = defaults["category"]
        temp_df["_ingested_at"] = ingested_ts

        reasons = pd.Series("", index=temp_df.index)
        reasons = reasons.where(temp_df["source"].isin(allowed_sources), reasons + "invalid_source; ")

        rid_stripped = temp_df["review_id"].fillna("").astype(str).str.strip()
        reasons = reasons.where(rid_stripped != "", reasons + "missing_review_id; ")
        reasons = reasons.where(~rid_stripped.duplicated(keep="first"), reasons + "duplicate_review_id; ")

        pid_stripped = temp_df["product_id"].fillna("").astype(str).str.strip()
        reasons = reasons.where(pid_stripped != "", reasons + "missing_product_id; ")

        pname_stripped = temp_df["product_name"].fillna("").astype(str).str.strip()
        reasons = reasons.where(pname_stripped.str.len() >= 2, reasons + "missing_or_invalid_product_name; ")

        rtext_len = temp_df["review_text"].fillna("").astype(str).str.strip().str.len()
        reasons = reasons.where(rtext_len >= min_len, reasons + f"text_length_lt_{min_len}; ")

        rating_str = temp_df["rating"].fillna("").astype(str).str.strip()
        rating_num = pd.to_numeric(rating_str, errors="coerce")
        bad_rating = (rating_str != "") & (rating_num.isna() | (rating_num < 1) | (rating_num > 5) | (rating_num % 1 != 0))
        reasons = reasons.where(~bad_rating, reasons + "invalid_rating_range; ")

        temp_df["failure_reason"] = reasons

        failed_chunk = temp_df[temp_df["failure_reason"] != ""][failed_cols]
        valid_chunk = temp_df[temp_df["failure_reason"] == ""][bronze_cols].copy()

        if not valid_chunk.empty:
            valid_chunk["review_id"] = valid_chunk["review_id"].astype(str).str.strip()
            valid_chunk["product_id"] = valid_chunk["product_id"].astype(str).str.strip()
            valid_chunk["product_name"] = valid_chunk["product_name"].astype(str).str.strip()
            valid_chunk["rating"] = pd.to_numeric(valid_chunk["rating"], errors="coerce").astype("Int64")
            valid_chunk.to_csv(
                bronze_path,
                mode="a" if wrote_bronze else "w",
                header=not wrote_bronze,
                index=False,
                encoding="utf-8-sig",
            )
            wrote_bronze = True
            valid_rows += len(valid_chunk)

        if not failed_chunk.empty:
            failed_chunk.to_csv(
                failed_path,
                mode="a" if wrote_failed else "w",
                header=not wrote_failed,
                index=False,
                encoding="utf-8-sig",
            )
            wrote_failed = True
            failed_rows += len(failed_chunk)

        del raw_chunk, temp_df, valid_chunk, failed_chunk
        gc.collect()

    logger.info(
        f"Micro-batch ingestion completed (batch_size={effective_batch_size}): "
        f"{total_rows:,} read | {valid_rows:,} valid bronze | {failed_rows:,} dropped"
    )
    return {"total": total_rows, "valid": valid_rows, "failed": failed_rows}


if __name__ == "__main__":
    run_ingestion()