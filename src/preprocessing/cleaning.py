from __future__ import annotations

import html
import os
import re
from datetime import datetime, timezone

import pandas as pd

from src.utils.common import atomic_write_csv, load_config
from src.utils.logger import get_logger

logger = get_logger("cleaning")

HTML_TAG_PATTERN = re.compile(r"<[^>]+>")
URL_PATTERN = re.compile(r"https?://\S+|www\.\S+", flags=re.IGNORECASE)
WHITESPACE_PATTERN = re.compile(r"\s+")
TOKEN_PATTERN = re.compile(r"[a-zA-Z\u00C0-\u024F']+")

ARABIC_CHAR_PATTERN = re.compile(r"[\u0600-\u06FF]")
CYRILLIC_PATTERN = re.compile(r"[\u0400-\u04FF]")
CJK_PATTERN = re.compile(r"[\u4E00-\u9FFF\u3040-\u30FF\uAC00-\uD7AF]")
OTHER_NON_LATIN_PATTERN = re.compile(r"[\u0370-\u03FF\u0590-\u05FF\u0900-\u097F\u0E00-\u0E7F]")

LANG_MAP = {
    "en": "en", "en-us": "en", "en-gb": "en", "eng": "en", "english": "en",
    "ar": "ar", "ar-eg": "ar", "ar-sa": "ar", "ar-ae": "ar", "ara": "ar", "arabic": "ar",
    "es": "es", "es-es": "es", "es-mx": "es", "spa": "es", "spanish": "es",
    "fr": "fr", "fr-fr": "fr", "fra": "fr", "fre": "fr", "french": "fr",
    "de": "de", "de-de": "de", "deu": "de", "ger": "de", "german": "de",
    "it": "it", "ita": "it", "italian": "it",
    "pt": "pt", "por": "pt", "portuguese": "pt",
}

EN_STOPWORDS = {
    "the", "and", "is", "are", "was", "were", "it", "this", "that", "for", "with",
    "very", "good", "great", "love", "loved", "nice", "size", "fit", "fits",
    "not", "but", "have", "has", "had", "my", "you", "your", "they", "them",
    "from", "on", "of", "to", "in", "be", "would", "will", "just", "really",
}
ES_MARKERS = {
    "el", "los", "las", "un", "una", "unos", "unas", "que", "de", "es", "son",
    "muy", "pero", "por", "para", "con", "mi", "sus", "su", "excelente", "bueno",
    "buena", "producto", "productos", "gracias", "encanto", "encantó", "encantaron",
    "felicitaciones", "calidad", "talla", "hermoso", "hermosa", "bonito", "bonita",
    "bellisima", "bellísima", "joya", "extraordinarios", "quedó", "quedo", "está",
}
FR_MARKERS = {
    "le", "les", "des", "une", "est", "sont", "très", "pas", "pour", "avec",
    "dans", "sur", "produit", "merci", "bien", "taille", "qualité", "couleur",
    "parfait", "parfaite", "joli", "jolie", "adore", "vraiment", "plus", "mais",
}
DE_MARKERS = {
    "der", "die", "das", "und", "ist", "sind", "sehr", "nicht", "für", "mit",
    "auf", "aber", "ein", "eine", "produkt", "qualität", "größe", "farbe",
    "gut", "schön", "danke", "passt", "leider", "wieder", "auch", "noch",
}

SILVER_COLS = [
    "review_id", "product_id", "product_name", "category",
    "review_title", "review_text", "language", "rating",
    "review_date", "has_original_date", "source", "_ingested_at", "_cleaned_at",
]


def _append_csv_safe(df: pd.DataFrame, path: str) -> None:
    if df.empty:
        return
    exists = os.path.exists(path) and os.path.getsize(path) > 0
    if not exists:
        atomic_write_csv(df, path, index=False, encoding="utf-8-sig")
    else:
        df.to_csv(path, mode="a", header=False, index=False, encoding="utf-8")


def clean_text_in_place(series: pd.Series) -> pd.Series:
    s = series.fillna("").astype(str)
    has_amp = s.str.contains("&", regex=False)
    if has_amp.any():
        s = s.copy()
        s.loc[has_amp] = s.loc[has_amp].apply(html.unescape)
    s = s.str.replace(HTML_TAG_PATTERN, " ", regex=True)
    s = s.str.replace(URL_PATTERN, " ", regex=True)
    return s.str.replace(WHITESPACE_PATTERN, " ", regex=True).str.strip()


def _detect_language_from_text(text: str) -> str:
    if not text:
        return "other"

    ar_count = len(ARABIC_CHAR_PATTERN.findall(text))
    if ar_count >= 2:
        latin_count = sum(1 for ch in text if ("a" <= ch.lower() <= "z"))
        if ar_count >= latin_count * 0.2:
            return "ar"
    elif ar_count == 1 and len(text.strip()) <= 6:
        return "ar"

    if CYRILLIC_PATTERN.search(text):
        return "ru"
    if CJK_PATTERN.search(text):
        return "cjk"
    if OTHER_NON_LATIN_PATTERN.search(text):
        return "other"

    tokens = {t.lower() for t in TOKEN_PATTERN.findall(text)}
    if not tokens:
        return "other"

    en_score = len(tokens & EN_STOPWORDS)
    es_score = len(tokens & ES_MARKERS)
    fr_score = len(tokens & FR_MARKERS)
    de_score = len(tokens & DE_MARKERS)

    has_es_punct = any(ch in text for ch in ("ñ", "Ñ", "¿", "¡"))
    if has_es_punct:
        es_score += 2

    best_lang, best_score = max(
        [("es", es_score), ("fr", fr_score), ("de", de_score)],
        key=lambda x: x[1],
    )
    if best_score >= 2 and (en_score == 0 or best_score >= en_score * 2 + 1):
        return best_lang

    return "en"


def normalize_language(df: pd.DataFrame) -> pd.Series:
    if "language" in df.columns:
        normalized = (
            df["language"]
            .fillna("")
            .astype(str)
            .str.strip()
            .str.lower()
            .map(LANG_MAP)
        )
    else:
        normalized = pd.Series([pd.NA] * len(df), index=df.index, dtype="object")

    missing_mask = normalized.isna()
    if missing_mask.any():
        detected = df.loc[missing_mask, "review_text"].fillna("").astype(str).apply(_detect_language_from_text)
        normalized.loc[missing_mask] = detected
    return normalized


def _load_existing_ids(csv_path: str) -> set[str]:
    if not os.path.exists(csv_path) or os.path.getsize(csv_path) == 0:
        return set()
    ids: set[str] = set()
    try:
        for chunk in pd.read_csv(csv_path, usecols=["review_id"], dtype=str, chunksize=100_000, encoding="utf-8-sig"):
            ids.update(chunk["review_id"].dropna().str.strip())
    except (ValueError, pd.errors.EmptyDataError):
        return set()
    return ids


def _find_existing_content_pairs(silver_path: str, candidate_pids: set[str]) -> set[tuple[str, str]]:
    if not candidate_pids or not os.path.exists(silver_path) or os.path.getsize(silver_path) == 0:
        return set()
    pairs: set[tuple[str, str]] = set()
    try:
        for chunk in pd.read_csv(
            silver_path,
            usecols=["product_id", "review_text"],
            dtype=str,
            chunksize=100_000,
            encoding="utf-8-sig",
        ):
            matched = chunk[chunk["product_id"].fillna("").str.strip().isin(candidate_pids)]
            if not matched.empty:
                for pid, txt in zip(matched["product_id"], matched["review_text"]):
                    pairs.add((str(pid).strip(), str(txt).strip()))
    except (ValueError, pd.errors.EmptyDataError):
        return set()
    return pairs


def run_cleaning(config_path: str = "config/config.yaml") -> pd.DataFrame:
    config = load_config(config_path)
    paths = config["paths"]
    defaults = config["schema_defaults"]
    min_len = int(defaults.get("min_text_length", 3))
    allowed_langs = {str(x).lower() for x in defaults.get("allowed_languages", ["en", "ar"])}

    bronze_path = os.path.join(paths["bronze_dir"], "bronze_reviews.csv")
    silver_path = os.path.join(paths["silver_dir"], "silver_reviews.csv")
    failed_path = os.path.join(paths["failed_dir"], "failed_cleaning.csv")

    if not os.path.exists(bronze_path) or os.path.getsize(bronze_path) == 0:
        logger.warning(f"Bronze file not found or empty at {bronze_path}. Returning empty Silver frame.")
        return pd.DataFrame(columns=SILVER_COLS)

    os.makedirs(paths["silver_dir"], exist_ok=True)
    os.makedirs(paths["failed_dir"], exist_ok=True)

    already_processed_ids = _load_existing_ids(silver_path) | _load_existing_ids(failed_path)

    new_chunks: list[pd.DataFrame] = []
    for chunk in pd.read_csv(bronze_path, dtype=str, chunksize=100_000, encoding="utf-8-sig"):
        rid_clean = chunk["review_id"].fillna("").astype(str).str.strip()
        pending = chunk[~rid_clean.isin(already_processed_ids)]
        if not pending.empty:
            new_chunks.append(pending)

    if not new_chunks:
        logger.info("Cleaning completed: 0 bronze | 0 silver | 0 dropped")
        return pd.DataFrame(columns=SILVER_COLS)

    df = pd.concat(new_chunks, ignore_index=True)
    initial_count = len(df)

    df["review_id"] = df["review_id"].fillna("").astype(str).str.strip()
    df["product_id"] = df["product_id"].fillna("").astype(str).str.strip()
    df["review_text"] = clean_text_in_place(df["review_text"])
    if "review_title" in df.columns:
        df["review_title"] = clean_text_in_place(df["review_title"]).replace("", pd.NA)
    else:
        df["review_title"] = pd.NA

    reasons = pd.Series("", index=df.index, dtype="object")

    invalid_cleaned = df["review_text"].str.len() < min_len
    reasons = reasons.where(~invalid_cleaned, reasons + f"text_length_lt_{min_len}; ")

    candidate_pids = set(df.loc[~invalid_cleaned, "product_id"])
    existing_pairs = _find_existing_content_pairs(silver_path, candidate_pids)
    dup_in_batch = (~invalid_cleaned) & df.duplicated(subset=["product_id", "review_text"], keep="first")
    dup_in_silver = pd.Series(
        [
            (not bad) and ((pid, txt) in existing_pairs)
            for bad, pid, txt in zip(invalid_cleaned, df["product_id"], df["review_text"])
        ],
        index=df.index,
    )
    reasons = reasons.where(~(dup_in_batch | dup_in_silver), reasons + "duplicate_review_content; ")

    df["language"] = normalize_language(df)
    unsupported_lang = ~df["language"].isin(allowed_langs)
    reasons = reasons.where(~unsupported_lang, reasons + "unsupported_language; ")

    df["failure_reason"] = reasons.astype(str).str.strip().str.rstrip(";").str.strip()

    failed_df = df[df["failure_reason"] != ""].copy()
    valid_df = df[df["failure_reason"] == ""].drop(columns=["failure_reason"]).copy()

    if not valid_df.empty:
        today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        fallback_dates = (
            pd.to_datetime(valid_df["_ingested_at"], utc=True, errors="coerce")
            .dt.strftime("%Y-%m-%d")
            .fillna(today_str)
        )
        if "review_date" in valid_df.columns:
            parsed_dates = pd.to_datetime(
                valid_df["review_date"], format="mixed", utc=True, errors="coerce"
            ).dt.strftime("%Y-%m-%d")
            valid_df["has_original_date"] = parsed_dates.notna().astype(int)
            valid_df["review_date"] = parsed_dates.fillna(fallback_dates)
        else:
            valid_df["has_original_date"] = 0
            valid_df["review_date"] = fallback_dates

        valid_df["_cleaned_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for col in SILVER_COLS:
            if col not in valid_df.columns:
                valid_df[col] = pd.NA
        valid_df = valid_df[SILVER_COLS]
        _append_csv_safe(valid_df, silver_path)

    if not failed_df.empty:
        _append_csv_safe(failed_df, failed_path)

    logger.info(
        f"Cleaning completed: {initial_count:,} bronze | {len(valid_df):,} silver | {len(failed_df):,} dropped"
    )
    return valid_df


if __name__ == "__main__":
    run_cleaning()