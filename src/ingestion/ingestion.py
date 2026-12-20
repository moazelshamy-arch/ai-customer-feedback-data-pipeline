from __future__ import annotations

import gc
import glob
import hashlib
import io
import json
import os
import contextlib
import sqlite3
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from src.utils.common import atomic_write_csv, atomic_write_json, load_config
from src.utils.logger import get_logger

logger = get_logger("ingestion")

ALLOWED_SOURCES = {
    "Amazon_Scraped",
    "Synthetic_Generated",
    "API",
    "Kaggle",
    "Manual_Upload",
}

INVALID_TOKENS = {"", "nan", "none", "null", "n/a", "na", "unknown"}

PRODUCT_ID_ALIASES = ["product_id", "asin", "item_id", "parent_asin", "sku", "id"]
PRODUCT_NAME_ALIASES = ["product_name", "item_name", "name", "product_title", "product"]
REVIEW_TITLE_ALIASES = ["review_title", "title", "summary", "headline", "review_headline"]
REVIEW_TEXT_ALIASES = ["review_text", "text", "review", "body", "comment", "content", "reviews"]
RATING_ALIASES = ["rating", "stars", "score", "overall", "star_rating"]
LANGUAGE_ALIASES = ["language", "lang", "locale"]
DATE_ALIASES = ["review_date", "date", "timestamp", "time", "created_at", "reviewtime"]
REVIEW_ID_ALIASES = ["review_id", "feedback_id"]

BRONZE_COLS = [
    "review_id", "product_id", "product_name", "category",
    "review_title", "review_text", "rating", "source",
    "_ingested_at", "review_date", "language",
]
FAILED_COLS = BRONZE_COLS + ["failure_reason"]


def _is_valid_token(val: Any) -> bool:
    if val is None or pd.isna(val):
        return False
    return str(val).strip().lower() not in INVALID_TOKENS


def is_valid_product_name(pn: Any, rt: Any = None, rx: Any = None) -> bool:
    if not _is_valid_token(pn):
        return False
    s = str(pn).strip()
    if len(s) < 2:
        return False
    if rt is not None and not pd.isna(rt) and s == str(rt).strip():
        return False
    if rx is not None and not pd.isna(rx) and s == str(rx).strip():
        return False
    return True


def build_rename_map(columns: list[str], is_catalog_file: bool = False) -> dict[str, str]:
    clean_cols = [c.lstrip("\ufeff").strip() for c in columns]
    lower_to_orig = {c.lower(): c for c in clean_cols}
    rename_map: dict[str, str] = {}

    alias_groups = [
        ("review_id", REVIEW_ID_ALIASES),
        ("review_text", REVIEW_TEXT_ALIASES),
        ("product_id", PRODUCT_ID_ALIASES),
        ("product_name", PRODUCT_NAME_ALIASES + (["title"] if is_catalog_file else [])),
        ("review_title", [] if is_catalog_file else REVIEW_TITLE_ALIASES),
        ("rating", RATING_ALIASES),
        ("language", LANGUAGE_ALIASES),
        ("review_date", DATE_ALIASES),
    ]
    used_sources: set[str] = set()
    for target_col, aliases in alias_groups:
        if target_col in clean_cols:
            used_sources.add(target_col)
            continue
        for alias in aliases:
            orig = lower_to_orig.get(alias)
            if orig and orig not in used_sources:
                rename_map[orig] = target_col
                used_sources.add(orig)
                break
    return rename_map


def standardize_columns(df: pd.DataFrame, is_catalog_file: bool = False) -> pd.DataFrame:
    df = df.copy()
    df.columns = [c.lstrip("\ufeff").strip() for c in df.columns]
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


def _append_csv_safe(df: pd.DataFrame, path: str) -> None:
    if df.empty:
        return
    exists = os.path.exists(path) and os.path.getsize(path) > 0
    if not exists:
        atomic_write_csv(df, path, index=False, encoding="utf-8-sig")
    else:
        df.to_csv(path, mode="a", header=False, index=False, encoding="utf-8")


def _load_state(state_path: str) -> dict[str, Any]:
    if os.path.exists(state_path):
        try:
            with open(state_path, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return data
        except Exception as exc:
            logger.warning(f"Could not parse ingestion state at {state_path} ({exc}). Resetting cursor.")
    return {"file_idx": 0, "file_name": None, "row_offset": 0, "byte_offset": 0, "batch_num": 0}


def _read_one_csv_record(fh) -> bytes:
    """Reads one complete RFC-4180 CSV record in binary mode (UTF-8 & multiline-quote safe)."""
    chunks: list[bytes] = []
    in_quotes = False
    while True:
        line = fh.readline()
        if not line:
            break
        chunks.append(line)
        if line.count(b'"') % 2 == 1:
            in_quotes = not in_quotes
        if not in_quotes:
            break
    return b"".join(chunks)


def _read_csv_slice_by_offset(
    file_path: str,
    byte_offset: int,
    row_offset: int,
    max_rows: int,
    offset_is_trusted: bool,
) -> tuple[pd.DataFrame, int, int, bool]:
    """
    Reads up to `max_rows` records starting at `byte_offset` in O(max_rows) time.
    If legacy state lacks `byte_offset`, advances `row_offset` records once to compute it.
    Returns (dataframe, new_byte_offset, rows_read, reached_eof).
    """
    with open(file_path, "rb") as fh:
        header_bytes = _read_one_csv_record(fh)
        if not header_bytes:
            return pd.DataFrame(), fh.tell(), 0, True
        header_end = fh.tell()

        if offset_is_trusted and byte_offset >= header_end:
            fh.seek(byte_offset)
        else:
            fh.seek(header_end)
            for _ in range(max(0, row_offset)):
                skipped = _read_one_csv_record(fh)
                if not skipped:
                    return pd.DataFrame(), fh.tell(), 0, True

        record_buf: list[bytes] = []
        rows_read = 0
        reached_eof = False

        while rows_read < max_rows:
            rec = _read_one_csv_record(fh)
            if not rec:
                reached_eof = True
                break
            if not rec.strip():
                continue
            record_buf.append(rec)
            rows_read += 1

        new_byte_offset = fh.tell()

    if rows_read == 0:
        return pd.DataFrame(), new_byte_offset, 0, True

    payload = (header_bytes + b"".join(record_buf)).decode("utf-8-sig", errors="replace")
    try:
        df = pd.read_csv(io.StringIO(payload), dtype=str, low_memory=False)
    except pd.errors.EmptyDataError:
        return pd.DataFrame(), new_byte_offset, 0, reached_eof

    return df, new_byte_offset, len(df), reached_eof


def _read_micro_batch(
    review_files: list[tuple[int, str, str]],
    batch_size: int,
    state_path: str,
    loop_demo: bool = False,
) -> tuple[list[tuple[int, str, int, pd.DataFrame]], dict[str, Any] | None]:
    state = _load_state(state_path)
    saved_name = state.get("file_name")
    file_pos = int(state.get("file_idx", 0))
    row_offset = int(state.get("row_offset", 0))
    byte_offset = int(state.get("byte_offset", 0))
    has_trusted_offset = "byte_offset" in state and byte_offset > 0
    batch_num = int(state.get("batch_num", 0)) + 1

    if saved_name:
        matched_pos = next((idx for idx, (_, _, fname) in enumerate(review_files) if fname == saved_name), None)
        if matched_pos is not None:
            file_pos = matched_pos
        else:
            file_pos, row_offset, byte_offset, has_trusted_offset = 0, 0, 0, False

    if file_pos >= len(review_files):
        if loop_demo:
            file_pos, row_offset, byte_offset, has_trusted_offset = 0, 0, 0, False
        else:
            return [], None

    collected: list[tuple[int, str, int, pd.DataFrame]] = []
    remaining = batch_size

    while remaining > 0 and file_pos < len(review_files):
        f_idx, f_path, f_name = review_files[file_pos]
        slice_df, new_byte_offset, read_count, reached_eof = _read_csv_slice_by_offset(
            file_path=f_path,
            byte_offset=byte_offset,
            row_offset=row_offset,
            max_rows=remaining,
            offset_is_trusted=has_trusted_offset,
        )

        if read_count == 0:
            file_pos += 1
            row_offset = 0
            byte_offset = 0
            has_trusted_offset = False
            if file_pos >= len(review_files) and loop_demo:
                file_pos = 0
                break
            continue

        collected.append((f_idx, f_name, row_offset, slice_df))
        row_offset += read_count
        byte_offset = new_byte_offset
        has_trusted_offset = True
        remaining -= read_count

        if reached_eof:
            file_pos += 1
            row_offset = 0
            byte_offset = 0
            has_trusted_offset = False
            if file_pos >= len(review_files) and loop_demo:
                file_pos = 0
                break

    next_file_name = review_files[file_pos][2] if file_pos < len(review_files) else None
    new_state = {
        "file_idx": file_pos,
        "file_name": next_file_name,
        "row_offset": row_offset,
        "byte_offset": byte_offset,
        "batch_num": batch_num,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    return collected, new_state


def _catalog_fingerprint(catalog_files: list[str]) -> str:
    meta = []
    for path in sorted(catalog_files):
        st = os.stat(path)
        meta.append({"path": os.path.abspath(path), "size": st.st_size, "mtime_ns": st.st_mtime_ns})
    return hashlib.sha256(json.dumps(meta, sort_keys=True).encode("utf-8")).hexdigest()


def _ensure_catalog_cache(catalog_files: list[str], state_dir: str) -> str:
    os.makedirs(state_dir, exist_ok=True)
    db_path = os.path.join(state_dir, "catalog_cache.sqlite")
    fingerprint = _catalog_fingerprint(catalog_files)

    if os.path.exists(db_path):
        try:
            with contextlib.closing(sqlite3.connect(db_path)) as conn:
                row = conn.execute("SELECT value FROM meta WHERE key = 'fingerprint'").fetchone()
                if row and row[0] == fingerprint:
                    return db_path
        except sqlite3.Error:
            pass

    tmp_db = db_path + ".tmp"
    if os.path.exists(tmp_db):
        os.remove(tmp_db)

    logger.info(f"Building SQLite product catalog cache from {len(catalog_files)} catalog file(s)...")
    inserted = 0
    with contextlib.closing(sqlite3.connect(tmp_db)) as conn:
        conn.execute("PRAGMA journal_mode=OFF")
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("CREATE TABLE catalog (product_id TEXT PRIMARY KEY, product_name TEXT NOT NULL)")
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")

        for f_path in catalog_files:
            raw_cols = [c.lstrip("\ufeff").strip() for c in pd.read_csv(f_path, nrows=0, encoding="utf-8-sig").columns]
            rmap = build_rename_map(raw_cols, is_catalog_file=True)
            inv_map = {v: k for k, v in rmap.items()}
            pid_col = inv_map.get("product_id", "product_id" if "product_id" in raw_cols else None)
            pname_col = inv_map.get("product_name", "product_name" if "product_name" in raw_cols else None)
            if not pid_col or not pname_col:
                continue

            for chunk in pd.read_csv(
                f_path,
                usecols=[pid_col, pname_col],
                dtype=str,
                chunksize=100_000,
                low_memory=False,
                encoding="utf-8-sig",
            ):
                chunk.columns = [c.lstrip("\ufeff").strip() for c in chunk.columns]
                chunk = chunk.rename(columns={pid_col: "product_id", pname_col: "product_name"})
                pairs = []
                for pid, pname in zip(chunk["product_id"], chunk["product_name"]):
                    if _is_valid_token(pid) and is_valid_product_name(pname):
                        pairs.append((str(pid).strip(), str(pname).strip()))
                if pairs:
                    conn.executemany(
                        "INSERT OR IGNORE INTO catalog (product_id, product_name) VALUES (?, ?)",
                        pairs,
                    )
                    inserted += len(pairs)
                del chunk, pairs
            gc.collect()

        conn.execute("INSERT INTO meta (key, value) VALUES ('fingerprint', ?)", (fingerprint,))
        conn.commit()

    os.replace(tmp_db, db_path)
    logger.info(f"Catalog cache ready ({inserted:,} candidate mappings scanned) -> {db_path}")
    return db_path


def _lookup_catalog_names(catalog_files: list[str], needed_pids: set[str], state_dir: str) -> dict[str, str]:
    clean_pids = [p for p in needed_pids if _is_valid_token(p)]
    if not catalog_files or not clean_pids:
        return {}

    db_path = _ensure_catalog_cache(catalog_files, state_dir)
    found: dict[str, str] = {}
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        for i in range(0, len(clean_pids), 900):
            batch = clean_pids[i : i + 900]
            placeholders = ",".join("?" for _ in batch)
            rows = conn.execute(
                f"SELECT product_id, product_name FROM catalog WHERE product_id IN ({placeholders})",
                batch,
            ).fetchall()
            for pid, pname in rows:
                found[pid] = pname
    return found


def _find_existing_review_ids(csv_path: str, candidate_ids: set[str]) -> set[str]:
    clean_candidates = {str(x).strip() for x in candidate_ids if _is_valid_token(x)}
    if not clean_candidates or not os.path.exists(csv_path) or os.path.getsize(csv_path) == 0:
        return set()
    found: set[str] = set()
    remaining = set(clean_candidates)
    try:
        with pd.read_csv(csv_path, usecols=["review_id"], dtype=str, chunksize=100_000, encoding="utf-8-sig") as reader:
            for chunk in reader:
                hits = set(chunk["review_id"].dropna().str.strip()) & remaining
                if hits:
                    found.update(hits)
                    remaining -= hits
                    if not remaining:
                        break
    except (ValueError, pd.errors.EmptyDataError):
        return set()
    return found


def _explode_bundled_reviews(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty or "review_text" not in df.columns:
        return df
    has_delim = df["review_text"].fillna("").astype(str).str.contains("|||", regex=False)
    if not has_delim.any():
        return df

    expanded_rows: list[dict[str, Any]] = []
    for row in df.to_dict("records"):
        raw_text = "" if pd.isna(row.get("review_text")) else str(row.get("review_text"))
        if "|||" not in raw_text:
            expanded_rows.append(row)
            continue

        texts = [t.strip() for t in raw_text.split("|||") if t.strip()]
        if not texts:
            expanded_rows.append(row)
            continue

        raw_title = "" if pd.isna(row.get("review_title")) else str(row.get("review_title"))
        titles = [t.strip() for t in raw_title.split("|||")] if raw_title else []
        base_rid = str(row.get("review_id", "")).strip()

        for idx, txt in enumerate(texts, start=1):
            new_row = dict(row)
            new_row["review_id"] = f"{base_rid}_P{idx:03d}" if base_rid else pd.NA
            new_row["review_text"] = txt
            if len(titles) == len(texts):
                new_row["review_title"] = titles[idx - 1] or pd.NA
            elif titles:
                new_row["review_title"] = titles[0] or pd.NA
            expanded_rows.append(new_row)

    return pd.DataFrame(expanded_rows)


def _process_chunk(
    file_idx: int,
    file_name: str,
    row_offset: int,
    raw_chunk: pd.DataFrame,
    defaults: dict[str, Any],
    allowed_sources: set[str],
    catalog_files: list[str],
    state_dir: str,
    ingested_ts: str,
    seen_bronze_ids: set[str],
    bronze_path: str,
    explode_bundled: bool,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    inferred = infer_source(file_name, defaults["default_source"])
    temp_df = standardize_columns(raw_chunk, is_catalog_file=False)
    n_chunk = len(temp_df)

    if "source" not in temp_df.columns:
        temp_df["source"] = inferred
    else:
        src_clean = temp_df["source"].fillna("").astype(str).str.strip()
        temp_df["source"] = src_clean.where(src_clean != "", inferred)

    if "review_id" not in temp_df.columns:
        temp_df["review_id"] = [
            f"REV_F{file_idx}_{i:07d}" for i in range(row_offset + 1, row_offset + n_chunk + 1)
        ]

    if explode_bundled:
        temp_df = _explode_bundled_reviews(temp_df)

    if "review_title" not in temp_df.columns:
        temp_df["review_title"] = pd.NA
    else:
        s_title = (
            temp_df["review_title"]
            .astype("string")
            .str.split("|||", regex=False)
            .str[0]
            .str.strip()
        )
        temp_df["review_title"] = s_title.replace("", pd.NA)

    if "product_name" not in temp_df.columns:
        temp_df["product_name"] = pd.NA

    if "product_id" in temp_df.columns:
        pid_clean = temp_df["product_id"].fillna("").astype(str).str.strip()
        valid_pid_mask = ~pid_clean.str.lower().isin(INVALID_TOKENS)

        missing_pname = temp_df["product_name"].apply(lambda x: not is_valid_product_name(x))
        if (missing_pname & valid_pid_mask).any() and catalog_files:
            needed_pids = set(pid_clean[missing_pname & valid_pid_mask])
            product_catalog = _lookup_catalog_names(catalog_files, needed_pids, state_dir)
            if product_catalog:
                mapped_names = pid_clean.map(product_catalog)
                replace_mask = missing_pname & mapped_names.notna()
                temp_df.loc[replace_mask, "product_name"] = mapped_names[replace_mask]

        still_missing = temp_df["product_name"].apply(lambda x: not is_valid_product_name(x))
        fallback_mask = still_missing & valid_pid_mask
        if fallback_mask.any():
            temp_df.loc[fallback_mask, "product_name"] = "Product_" + pid_clean[fallback_mask]
    else:
        temp_df["product_id"] = temp_df["product_name"].apply(
            lambda x: make_hash_product_id(str(x)) if is_valid_product_name(x) else pd.NA
        )

    if "review_date" in temp_df.columns:
        temp_df["review_date"] = temp_df["review_date"].astype("object")
        numeric_ts = pd.to_numeric(temp_df["review_date"], errors="coerce")
        ms_mask = numeric_ts > 1e11
        sec_mask = (numeric_ts > 1e8) & (numeric_ts <= 1e11)
        if ms_mask.any():
            temp_df.loc[ms_mask, "review_date"] = pd.to_datetime(
                numeric_ts[ms_mask], unit="ms", utc=True
            ).dt.strftime("%Y-%m-%d")
        if sec_mask.any():
            temp_df.loc[sec_mask, "review_date"] = pd.to_datetime(
                numeric_ts[sec_mask], unit="s", utc=True
            ).dt.strftime("%Y-%m-%d")

    for col in ("rating", "review_date", "language"):
        if col not in temp_df.columns:
            temp_df[col] = pd.NA

    temp_df["category"] = defaults["category"]
    temp_df["_ingested_at"] = ingested_ts

    min_len = int(defaults.get("min_text_length", 3))
    reasons = pd.Series("", index=temp_df.index, dtype="object")

    invalid_src = ~temp_df["source"].isin(allowed_sources)
    reasons = reasons.where(~invalid_src, reasons + "invalid_source; ")

    rid_stripped = temp_df["review_id"].fillna("").astype(str).str.strip()
    rid_missing = rid_stripped.str.lower().isin(INVALID_TOKENS)
    reasons = reasons.where(~rid_missing, reasons + "missing_review_id; ")

    existing_ids = _find_existing_review_ids(bronze_path, set(rid_stripped[~rid_missing]))
    dup_in_batch = (~rid_missing) & rid_stripped.duplicated(keep="first")
    dup_in_history = (~rid_missing) & rid_stripped.isin(existing_ids | seen_bronze_ids)
    reasons = reasons.where(~(dup_in_batch | dup_in_history), reasons + "duplicate_review_id; ")

    pid_stripped = temp_df["product_id"].fillna("").astype(str).str.strip()
    pid_missing = pid_stripped.str.lower().isin(INVALID_TOKENS)
    reasons = reasons.where(~pid_missing, reasons + "missing_product_id; ")

    valid_pname = [
        is_valid_product_name(pn, rt, rx)
        for pn, rt, rx in zip(
            temp_df["product_name"],
            temp_df["review_title"],
            temp_df["review_text"],
        )
    ]
    reasons = reasons.where(pd.Series(valid_pname, index=temp_df.index), reasons + "missing_or_invalid_product_name; ")

    rtext_len = temp_df["review_text"].fillna("").astype(str).str.strip().str.len()
    reasons = reasons.where(rtext_len >= min_len, reasons + f"text_length_lt_{min_len}; ")

    rating_str = temp_df["rating"].fillna("").astype(str).str.strip()
    rating_empty = rating_str.str.lower().isin(INVALID_TOKENS)
    rating_num = pd.to_numeric(rating_str, errors="coerce")
    bad_rating = (~rating_empty) & (rating_num.isna() | (rating_num < 1) | (rating_num > 5) | (rating_num % 1 != 0))
    reasons = reasons.where(~bad_rating, reasons + "invalid_rating_range; ")

    temp_df["failure_reason"] = reasons.astype(str).str.strip().str.rstrip(";").str.strip()

    failed_chunk = temp_df[temp_df["failure_reason"] != ""][FAILED_COLS].copy()
    valid_chunk = temp_df[temp_df["failure_reason"] == ""][BRONZE_COLS].copy()

    if not valid_chunk.empty:
        valid_chunk["review_id"] = valid_chunk["review_id"].astype(str).str.strip()
        valid_chunk["product_id"] = valid_chunk["product_id"].astype(str).str.strip()
        valid_chunk["product_name"] = valid_chunk["product_name"].astype(str).str.strip()
        valid_chunk["rating"] = pd.to_numeric(valid_chunk["rating"], errors="coerce").astype("Int64")
        seen_bronze_ids.update(valid_chunk["review_id"])

    return valid_chunk, failed_chunk


def _iter_full_file_chunks(review_files: list[tuple[int, str, str]], chunksize: int = 100_000):
    for f_idx, f_path, f_name in review_files:
        row_offset = 0
        for chunk in pd.read_csv(f_path, dtype=str, chunksize=chunksize, low_memory=False, encoding="utf-8-sig"):
            yield f_idx, f_name, row_offset, chunk
            row_offset += len(chunk)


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
        int(batch_size)
        if batch_size is not None
        else int(os.getenv("PIPELINE_BATCH_SIZE", pipeline_cfg.get("batch_size", 100)))
    )
    loop_demo = bool(pipeline_cfg.get("loop_demo", False))
    explode_bundled = bool(pipeline_cfg.get("explode_bundled_reviews", False))

    raw_dir = input_dir or paths["raw_dir"]
    csv_files = sorted(glob.glob(os.path.join(raw_dir, "*.csv")))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in raw directory: {raw_dir}")

    catalog_files: list[str] = []
    review_files: list[tuple[int, str, str]] = []

    for file_idx, file_path in enumerate(csv_files, start=1):
        header_cols = [c.lstrip("\ufeff").strip() for c in pd.read_csv(file_path, nrows=0, encoding="utf-8-sig").columns]
        has_review_col = any(a in {c.lower() for c in header_cols} for a in REVIEW_TEXT_ALIASES)
        if has_review_col:
            review_files.append((file_idx, file_path, os.path.basename(file_path)))
        else:
            catalog_files.append(file_path)

    if not review_files:
        raise ValueError("No review CSV files containing review text columns were found.")

    state_dir = paths.get("state_dir", "data/state")
    state_path = os.path.join(state_dir, "ingestion_state.json")
    os.makedirs(paths["bronze_dir"], exist_ok=True)
    os.makedirs(paths["failed_dir"], exist_ok=True)
    bronze_path = os.path.join(paths["bronze_dir"], "bronze_reviews.csv")
    failed_path = os.path.join(paths["failed_dir"], "failed_ingestion.csv")

    ingested_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    allowed_sources = ALLOWED_SOURCES | {defaults["default_source"]}

    pending_state: dict[str, Any] | None = None
    if effective_batch_size > 0:
        chunk_source, pending_state = _read_micro_batch(
            review_files=review_files,
            batch_size=effective_batch_size,
            state_path=state_path,
            loop_demo=loop_demo,
        )
    else:
        chunk_source = _iter_full_file_chunks(review_files)

    total_rows = valid_rows = failed_rows = 0
    seen_bronze_ids: set[str] = set()

    for file_idx, file_name, row_offset, raw_chunk in chunk_source:
        total_rows += len(raw_chunk)
        valid_chunk, failed_chunk = _process_chunk(
            file_idx=file_idx,
            file_name=file_name,
            row_offset=row_offset,
            raw_chunk=raw_chunk,
            defaults=defaults,
            allowed_sources=allowed_sources,
            catalog_files=catalog_files,
            state_dir=state_dir,
            ingested_ts=ingested_ts,
            seen_bronze_ids=seen_bronze_ids,
            bronze_path=bronze_path,
            explode_bundled=explode_bundled,
        )

        if not valid_chunk.empty:
            _append_csv_safe(valid_chunk, bronze_path)
            valid_rows += len(valid_chunk)

        if not failed_chunk.empty:
            _append_csv_safe(failed_chunk, failed_path)
            failed_rows += len(failed_chunk)

        del raw_chunk, valid_chunk, failed_chunk
        gc.collect()

    # Advance cursor ONLY after Bronze & quarantine writes succeed
    if pending_state is not None:
        atomic_write_json(pending_state, state_path)

    logger.info(
        f"Ingestion completed: {total_rows:,} total | {valid_rows:,} valid bronze | {failed_rows:,} dropped"
    )
    return {"total": total_rows, "valid": valid_rows, "failed": failed_rows}


if __name__ == "__main__":
    run_ingestion()