"""AI Sentiment & Issue Classification stage (Silver -> Gold).

Key guarantees:
- Strictly cumulative / append-only keyed by review_id (never deletes historical gold rows).
- Header-aligned CSV appends so existing gold_reviews.csv files stay schema-compatible.
- Batch checkpointing every `checkpoint_every` rows (safe resume on crash).
- Failed inference rows are appended to failed_ai_inference.csv (never overwritten).
- Lazy imports for torch/transformers so non-GPU test environments import cleanly.
- Dynamic id2label normalization and expected-value ai_rating in [1, 5].
- Injectable `predictor` hook for deterministic unit/smoke testing.
"""

from __future__ import annotations

import logging
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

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


DEFAULT_MODEL_NAME = "cardiffnlp/twitter-xlm-roberta-base-sentiment"

GOLD_COLS = [
    "review_id",
    "product_id",
    "product_name",
    "category",
    "review_title",
    "review_text",
    "language",
    "rating",
    "review_date",
    "has_original_date",
    "source",
    "_ingested_at",
    "_cleaned_at",
    "sentiment",
    "confidence",
    "ai_rating",
    "issue_type",
    "all_issues",
    "_model_name",
    "_enriched_at",
]

FAILED_AI_COLS = [
    "review_id",
    "product_id",
    "reason",
    "error_detail",
    "_failed_at",
]

_AR_BOUND_L = (
    r"(?:^|[\s\u060c,.!?\u061b:()\-])"
    r"(?:\u0648|\u0641|\u0628|\u0644|\u0627\u0644|\u0648\u0627\u0644|\u0628\u0627\u0644|\u0644\u0644)?"
)
_AR_BOUND_R = r"(?=$|[\s\u060c,.!?\u061b:()\-])"

ISSUE_PATTERNS: List[Tuple[str, re.Pattern[str]]] = [
    (
        "Sizing & Fit",
        re.compile(
            r"\b(?:size|sizing|fit|fits|fitted|fitting|too\s+small|too\s+big|too\s+large|too\s+tight|too\s+loose|"
            r"runs\s+small|runs\s+large|short|long|tight|loose|baggy|length|waist|sleeve|shoulder|true\s+to\s+size)\b|"
            + _AR_BOUND_L
            + r"(?:\u0645\u0642\u0627\u0633|\u0642\u064a\u0627\u0633|\u0636\u064a\u0642|\u0648\u0627\u0633\u0639|"
            r"\u0642\u0635\u064a\u0631|\u0637\u0648\u064a\u0644|\u0643\u0628\u064a\u0631|\u0635\u063a\u064a\u0631|"
            r"\u0645\u0636\u0628\u0648\u0637|\u0645\u0638\u0628\u0648\u0637)"
            + r"(?:\u0647|\u0629|\u064a\u0646|\u0627\u062a)?"
            + _AR_BOUND_R,
            re.IGNORECASE,
        ),
    ),
    (
        "Quality & Durability",
        re.compile(
            r"\b(?:quality|fabric|material|stitch|stitching|seam|seams|zipper|button|rip|ripped|tear|tore|torn|"
            r"hole|holes|fade|faded|shrunk|shrink|thin|feels?\s+cheap|cheaply\s+made|poorly\s+made|"
            r"durable|flimsy|pilling|defect|defective|broken|worn|wash|washed)\b|"
            + _AR_BOUND_L
            + r"(?:\u062e\u0627\u0645|\u0642\u0645\u0627\u0634|\u062c\u0648\u062f|\u062e\u064a\u0627\u0637|"
            r"\u062a\u0645\u0632\u0642|\u0645\u0642\u0637\u0648\u0639|\u0645\u062a\u064a\u0646|\u0633\u062d\u0627\u0628|"
            r"\u0632\u0631\u0627\u0631|\u062a\u063a\u0633\u064a\u0644|\u063a\u0633\u064a\u0644|\u0628\u0647\u062a|"
            r"\u0627\u0646\u0643\u0645\u0634|\u0631\u062f\u064a\u0621|\u0639\u064a\u0648\u0628|\u0639\u064a\u0628)"
            + r"(?:\u0647|\u0629|\u0627\u062a|\u064a\u0646)?"
            + _AR_BOUND_R,
            re.IGNORECASE,
        ),
    ),
    (
        "Shipping & Delivery",
        re.compile(
            r"\b(?:shipping|shipped|delivery|delivered|late|delayed|delay|arrived|arrive|missing|lost|wrong\s+item|"
            r"wrong\s+size|wrong\s+color|courier|carrier|fast\s+shipping|slow\s+shipping)\b|"
            + _AR_BOUND_L
            + r"(?:\u0634\u062d\u0646|\u062a\u0648\u0635\u064a\u0644|\u0648\u0635\u0644|\u0645\u062a\u0623\u062e\u0631|"
            r"\u0645\u062a\u0627\u062e\u0631|\u062a\u0623\u062e\u064a\u0631|\u062a\u0627\u062e\u064a\u0631|"
            r"\u0645\u0646\u062f\u0648\u0628|\u0645\u0641\u0642\u0648\u062f|\u062e\u0637\u0623|\u063a\u0644\u0637)"
            + r"(?:\u0647|\u0629|\u062a|\u0648\u0627)?"
            + _AR_BOUND_R,
            re.IGNORECASE,
        ),
    ),
    (
        "Color & Appearance",
        re.compile(
            r"\b(?:color|colour|shade|look|looks|picture|photo|image|different\s+from|ugly|cute|pretty|gorgeous|style|design|pattern)\b|"
            + _AR_BOUND_L
            + r"(?:\u0644\u0648\u0646|\u0627\u0644\u0648\u0627\u0646|\u0623\u0644\u0648\u0627\u0646|\u0634\u0643\u0644|"
            r"\u0635\u0648\u0631\u0647|\u0635\u0648\u0631\u0629|\u062a\u0635\u0645\u064a\u0645|\u0645\u062e\u062a\u0644\u0641|"
            r"\u0645\u0636\u0644\u0644|\u062c\u0645\u064a\u0644|\u0634\u064a\u0643)"
            + r"(?:\u0647|\u0629)?"
            + _AR_BOUND_R,
            re.IGNORECASE,
        ),
    ),
    (
        "Price & Value",
        re.compile(
            r"\b(?:price|priced|expensive|overpriced|cheap|value|worth|money|cost|bargain|refund|return|returned|exchange)\b|"
            + _AR_BOUND_L
            + r"(?:\u0633\u0639\u0631|\u063a\u0627\u0644\u064a|\u0631\u062e\u064a\u0635|\u0642\u064a\u0645|"
            r"\u0641\u0644\u0648\u0633|\u0627\u0633\u062a\u0631\u062c\u0627\u0639|\u0627\u0631\u062c\u0627\u0639|"
            r"\u0627\u0633\u062a\u0628\u062f\u0627\u0644|\u062a\u0628\u062f\u064a\u0644)"
            + r"(?:\u0647|\u0629)?"
            + _AR_BOUND_R,
            re.IGNORECASE,
        ),
    ),
    (
        "Packaging",
        re.compile(
            r"\b(?:packaging|package|packaged|box|bag|wrapped|wrapping|damaged\s+box|crushed|smell|smelled|odor|stain|stained|dirty)\b|"
            + _AR_BOUND_L
            + r"(?:\u062a\u063a\u0644\u064a\u0641|\u0639\u0644\u0628|\u0643\u0631\u062a\u0648\u0646|\u0643\u064a\u0633|"
            r"\u0631\u0627\u0626\u062d|\u0631\u064a\u062d|\u0628\u0642\u0639|\u0648\u0633\u062e|\u0645\u062a\u0633\u062e|\u062a\u0627\u0644\u0641)"
            + r"(?:\u0647|\u0629)?"
            + _AR_BOUND_R,
            re.IGNORECASE,
        ),
    ),
    (
        "Customer Service",
        re.compile(
            r"\b(?:customer\s+service|support|seller|vendor|response|responsive|rude|helpful|unhelpful|communication)\b|"
            + r"(?:^|[\s\u060c,.!?\u061b:()\-])(?:\u062e\u062f\u0645\u0629\s+\u0627\u0644\u0639\u0645\u0644\u0627\u0621|"
            r"\u0627\u0644\u062f\u0639\u0645|\u062f\u0639\u0645|\u0627\u0644\u0628\u0627\u0626\u0639|\u0628\u0627\u0626\u0639|"
            r"\u0627\u0644\u062a\u0639\u0627\u0645\u0644|\u062a\u0639\u0627\u0645\u0644|\u0627\u0644\u062a\u0648\u0627\u0635\u0644|\u062a\u0648\u0627\u0635\u0644|"
            r"\u0627\u0644\u0631\u062f|\u0639\u062f\u0645\s+\u0627\u0644\u0631\u062f|\u0644\u0645\s+\u064a\u0631\u062f)"
            + _AR_BOUND_R,
            re.IGNORECASE,
        ),
    ),
]


def _normalize_label(raw_label: str) -> str:
    label = str(raw_label or "").strip().upper()
    if label in {"POS", "POSITIVE", "LABEL_2", "2"}:
        return "POSITIVE"
    if label in {"NEU", "NEUTRAL", "LABEL_1", "1"}:
        return "NEUTRAL"
    if label in {"NEG", "NEGATIVE", "LABEL_0", "0"}:
        return "NEGATIVE"
    return "NEUTRAL"


def _compute_ai_rating(sentiment: str, confidence: float, probs: Optional[Dict[str, float]] = None) -> int:
    if probs:
        p_neg = float(probs.get("NEGATIVE", 0.0))
        p_neu = float(probs.get("NEUTRAL", 0.0))
        p_pos = float(probs.get("POSITIVE", 0.0))
        expected = 1.0 * p_neg + 3.0 * p_neu + 5.0 * p_pos
        return int(min(5, max(1, round(expected))))
    conf = min(1.0, max(0.0, float(confidence)))
    if sentiment == "POSITIVE":
        return 5 if conf >= 0.65 else 4
    if sentiment == "NEGATIVE":
        return 1 if conf >= 0.65 else 2
    return 3


def classify_issues(text: str, sentiment: str) -> Tuple[str, str]:
    if sentiment == "POSITIVE":
        return ("No Issue", "")
    clean = str(text or "").strip()
    if not clean:
        return ("General", "")
    matched = [name for name, pattern in ISSUE_PATTERNS if pattern.search(clean)]
    if not matched:
        return ("General", "")
    return (matched[0], " | ".join(matched))


def _load_existing_ids(csv_path: Path, id_col: str = "review_id", chunksize: int = 100_000) -> set[str]:
    existing: set[str] = set()
    if not csv_path.exists() or csv_path.stat().st_size == 0:
        return existing
    for chunk in pd.read_csv(csv_path, usecols=[id_col], dtype=str, chunksize=chunksize, encoding="utf-8-sig"):
        vals = chunk[id_col].fillna("").astype(str).str.strip()
        existing.update(v for v in vals.tolist() if v)
    return existing


def _align_and_append_csv(df: pd.DataFrame, path: Path, default_cols: Sequence[str]) -> None:
    if df.empty:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and path.stat().st_size > 0:
        existing_cols = list(pd.read_csv(path, nrows=0, encoding="utf-8-sig").columns)
        aligned = df.copy()
        for col in existing_cols:
            if col not in aligned.columns:
                aligned[col] = ""
        aligned = aligned[existing_cols]
        with open(path, "rb+") as fh:
            fh.seek(0, os.SEEK_END)
            if fh.tell() > 0:
                fh.seek(-1, os.SEEK_END)
                if fh.read(1) not in (b"\n", b"\r"):
                    fh.write(b"\n")
        aligned.to_csv(path, mode="a", header=False, index=False, encoding="utf-8")
    else:
        ordered = df.copy()
        for col in default_cols:
            if col not in ordered.columns:
                ordered[col] = ""
        atomic_write_csv(ordered[list(default_cols)], path, index=False, encoding="utf-8-sig")


def _safe_truncate(value: Any, max_bytes: int, default: str = "") -> str:
    try:
        res = truncate_utf16(value, max_bytes)
    except TypeError:
        res = "" if value is None else str(value)[: max_bytes // 2]
    if res is None:
        return default
    out = str(res)
    return out if out and out.lower() != "nan" else default


def _build_default_predictor(
    model_name: str,
    batch_size: int,
    max_length: int,
    revision: Optional[str],
    logger: logging.Logger,
) -> Callable[[List[str]], List[Dict[str, Any]]]:
    import torch
    from transformers import AutoModelForSequenceClassification, AutoTokenizer

    device_str = "cuda" if torch.cuda.is_available() else "cpu"
    device = torch.device(device_str)
    load_kwargs: Dict[str, Any] = {}
    if revision:
        load_kwargs["revision"] = revision

    logger.info("Loading sentiment model '%s' on %s (max_length=%d, batch_size=%d)...", model_name, device_str, max_length, batch_size)
    last_err: Optional[Exception] = None
    tokenizer = None
    model = None
    for attempt in range(1, 4):
        try:
            tokenizer = AutoTokenizer.from_pretrained(model_name, **load_kwargs)
            model = AutoModelForSequenceClassification.from_pretrained(model_name, **load_kwargs)
            break
        except Exception as exc:
            last_err = exc
            logger.warning("Model load attempt %d/3 failed: %s", attempt, exc)
            if attempt < 3:
                time.sleep(2 * attempt)
    if tokenizer is None or model is None:
        logger.warning("Falling back to local Hugging Face cache (local_files_only=True)...")
        try:
            tokenizer = AutoTokenizer.from_pretrained(model_name, local_files_only=True, **load_kwargs)
            model = AutoModelForSequenceClassification.from_pretrained(model_name, local_files_only=True, **load_kwargs)
        except Exception as local_exc:
            raise RuntimeError(f"Failed to load model '{model_name}': {last_err}") from local_exc

    model.to(device)
    model.eval()

    raw_id2label = getattr(model.config, "id2label", None) or {0: "NEGATIVE", 1: "NEUTRAL", 2: "POSITIVE"}
    id2label = {int(k): _normalize_label(v) for k, v in raw_id2label.items()}
    logger.info("Model id2label mapping resolved: %s", id2label)

    def _predict(texts: List[str]) -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        with torch.inference_mode():
            for start in range(0, len(texts), batch_size):
                sub = [t if t.strip() else " " for t in texts[start : start + batch_size]]
                enc = tokenizer(
                    sub,
                    padding=True,
                    truncation=True,
                    max_length=max_length,
                    return_tensors="pt",
                )
                enc = {k: v.to(device) for k, v in enc.items()}
                logits = model(**enc).logits
                probs_tensor = torch.softmax(logits, dim=-1).detach().cpu().tolist()
                for row_probs in probs_tensor:
                    prob_map: Dict[str, float] = {"NEGATIVE": 0.0, "NEUTRAL": 0.0, "POSITIVE": 0.0}
                    for idx, p in enumerate(row_probs):
                        norm = id2label.get(idx, "NEUTRAL")
                        prob_map[norm] = prob_map.get(norm, 0.0) + float(p)
                    best_label = max(prob_map, key=lambda lbl: prob_map[lbl])
                    best_conf = prob_map[best_label]
                    results.append(
                        {
                            "sentiment": best_label,
                            "confidence": round(best_conf, 4),
                            "probs": prob_map,
                        }
                    )
        return results

    return _predict


def _run_chunk_prediction(
    chunk_df: pd.DataFrame,
    texts: List[str],
    predictor: Callable[[List[str]], List[Dict[str, Any]]],
    model_name: str,
    enriched_at: str,
    logger: logging.Logger,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    ok_rows: List[Dict[str, Any]] = []
    fail_rows: List[Dict[str, Any]] = []

    try:
        preds = predictor(texts)
        if len(preds) != len(texts):
            raise ValueError(f"Predictor returned {len(preds)} items for {len(texts)} inputs")
        paired = [(idx, pred, None) for idx, pred in enumerate(preds)]
    except Exception as batch_exc:
        logger.warning("Batch prediction failed (%s); falling back to single-row isolation.", batch_exc)
        paired = []
        for idx, text in enumerate(texts):
            try:
                single = predictor([text])
                if len(single) != 1:
                    raise ValueError(f"Expected 1 prediction, got {len(single)}")
                paired.append((idx, single[0], None))
            except Exception as row_exc:
                paired.append((idx, None, str(row_exc)))

    records = chunk_df.to_dict(orient="records")
    for idx, pred, err in paired:
        rec = dict(records[idx])
        rid = str(rec.get("review_id", "")).strip()
        pid = str(rec.get("product_id", "")).strip()
        if err is not None or pred is None:
            fail_rows.append(
                {
                    "review_id": rid,
                    "product_id": pid,
                    "reason": "inference_error",
                    "error_detail": _safe_truncate(err or "empty_prediction", 500, ""),
                    "_failed_at": enriched_at,
                }
            )
            continue

        sentiment = _normalize_label(pred.get("sentiment", "NEUTRAL"))
        confidence = min(1.0, max(0.0, float(pred.get("confidence", 0.0))))
        probs = pred.get("probs")
        ai_rating = _compute_ai_rating(sentiment, confidence, probs=probs if isinstance(probs, dict) else None)
        primary_issue, all_issues = classify_issues(texts[idx], sentiment)

        rec["sentiment"] = sentiment
        rec["confidence"] = round(confidence, 4)
        rec["ai_rating"] = int(ai_rating)
        rec["issue_type"] = primary_issue
        rec["all_issues"] = all_issues
        rec["_model_name"] = model_name
        rec["_enriched_at"] = enriched_at
        ok_rows.append(rec)

    return ok_rows, fail_rows


def run_sentiment_analysis(
    limit: Optional[int] = None,
    config_path: str = "config/config.yaml",
    predictor: Optional[Callable[[List[str]], List[Dict[str, Any]]]] = None,
    retry_failed: bool = False,
) -> pd.DataFrame:
    cfg = load_config(config_path)
    paths = cfg.get("paths", {})
    ai_cfg = cfg.get("ai_model") or cfg.get("ai") or {}

    silver_dir = Path(paths.get("silver_dir", "data/silver"))
    gold_dir = Path(paths.get("gold_dir", "data/gold"))
    failed_dir = Path(paths.get("failed_dir", "data/failed"))
    logs_dir = paths.get("logs_dir", "logs")
    logger = setup_logger("sentiment", logs_dir)

    silver_path = silver_dir / "silver_reviews.csv"
    gold_path = gold_dir / "gold_reviews.csv"
    failed_path = failed_dir / "failed_ai_inference.csv"

    if not silver_path.exists() or silver_path.stat().st_size == 0:
        logger.warning("Silver file not found or empty: %s", silver_path)
        return pd.DataFrame(columns=GOLD_COLS)

    model_name = str(ai_cfg.get("sentiment_model", DEFAULT_MODEL_NAME))
    batch_size = max(1, int(ai_cfg.get("batch_size", 64)))
    max_length = max(32, int(ai_cfg.get("max_length", 256)))
    checkpoint_every = max(1, int(ai_cfg.get("checkpoint_every", 1000)))
    revision = ai_cfg.get("sentiment_revision") or None

    existing_ids = _load_existing_ids(gold_path, id_col="review_id")
    skipped_ids = set(existing_ids)
    if not retry_failed:
        skipped_ids.update(_load_existing_ids(failed_path, id_col="review_id"))

    pending_chunks: List[pd.DataFrame] = []
    seen_in_run: set[str] = set()
    remaining_limit = limit if (limit is not None and limit > 0) else None

    for chunk in pd.read_csv(silver_path, dtype=str, chunksize=50_000, encoding="utf-8-sig"):
        if "review_id" not in chunk.columns:
            raise ValueError(f"Missing required column 'review_id' in {silver_path}")
        rids = chunk["review_id"].fillna("").astype(str).str.strip()
        keep_mask = []
        for rid in rids.tolist():
            if not rid or rid in skipped_ids or rid in seen_in_run:
                keep_mask.append(False)
            else:
                seen_in_run.add(rid)
                keep_mask.append(True)
        filtered = chunk.loc[keep_mask]
        if filtered.empty:
            continue
        if remaining_limit is not None:
            filtered = filtered.head(remaining_limit)
            remaining_limit -= len(filtered)
        pending_chunks.append(filtered)
        if remaining_limit is not None and remaining_limit <= 0:
            break

    if not pending_chunks:
        logger.info("Sentiment skipped: 0 pending reviews (existing gold rows: %d)", len(existing_ids))
        return pd.DataFrame(columns=GOLD_COLS)

    pending_df = pd.concat(pending_chunks, ignore_index=True)
    if "review_title" not in pending_df.columns:
        pending_df["review_title"] = ""
    if "review_text" not in pending_df.columns:
        pending_df["review_text"] = ""

    if predictor is None:
        predictor = _build_default_predictor(model_name, batch_size, max_length, revision, logger)

    enriched_at = datetime.now(timezone.utc).isoformat()
    total_ok = 0
    total_fail = 0
    sentiment_counts: Dict[str, int] = {}
    new_gold_frames: List[pd.DataFrame] = []

    for start in range(0, len(pending_df), checkpoint_every):
        chunk_df = pending_df.iloc[start : start + checkpoint_every].copy()
        titles = chunk_df["review_title"].fillna("").astype(str).str.strip()
        bodies = chunk_df["review_text"].fillna("").astype(str).str.strip()
        texts = [
            f"{t}. {b}" if (t and b) else (b or t)
            for t, b in zip(titles.tolist(), bodies.tolist())
        ]

        ok_rows, fail_rows = _run_chunk_prediction(
            chunk_df=chunk_df,
            texts=texts,
            predictor=predictor,
            model_name=model_name,
            enriched_at=enriched_at,
            logger=logger,
        )

        if ok_rows:
            ok_df = pd.DataFrame(ok_rows)
            _align_and_append_csv(ok_df, gold_path, GOLD_COLS)
            total_ok += len(ok_df)
            for s_lbl, cnt in ok_df["sentiment"].value_counts().items():
                sentiment_counts[str(s_lbl)] = sentiment_counts.get(str(s_lbl), 0) + int(cnt)
            new_gold_frames.append(ok_df)

        if fail_rows:
            fail_df = pd.DataFrame(fail_rows)
            _align_and_append_csv(fail_df, failed_path, FAILED_AI_COLS)
            total_fail += len(fail_df)

        logger.info(
            "Sentiment checkpoint: %d/%d processed (ok=%d, failed=%d)",
            min(start + len(chunk_df), len(pending_df)),
            len(pending_df),
            total_ok,
            total_fail,
        )

    logger.info(
        "Sentiment completed: %d enriched | %d failed | counts=%s",
        total_ok,
        total_fail,
        sentiment_counts,
    )
    if new_gold_frames:
        return pd.concat(new_gold_frames, ignore_index=True)
    return pd.DataFrame(columns=GOLD_COLS)


if __name__ == "__main__":
    run_sentiment_analysis()
