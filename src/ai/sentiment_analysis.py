import argparse
import os
import re
import time
from datetime import datetime, timezone
import pandas as pd
import torch
import yaml
from transformers import AutoModelForSequenceClassification, AutoTokenizer
from src.utils.logger import get_logger

logger = get_logger("sentiment_analysis")

ISSUE_PATTERNS = [
    ("Sizing & Fit", re.compile(r"\b(size|sizing|fit|fits|small|large|tight|loose|short|long)\b|مقاس|ضيق|واسع|صغير|كبير|قصير|طويل", re.I)),
    ("Material & Quality", re.compile(r"\b(quality|fabric|material|stitching|torn|rip|cheap|broke|damaged)\b|خامة|قماش|تقفيل|مقطوع|رديء|سيء|بلاستيك", re.I)),
    ("Shipping & Delivery", re.compile(r"\b(shipping|delivery|late|arrived|package|packaging|courier|delay)\b|توصيل|شحن|متأخر|تأخير|مندوب|تغليف", re.I)),
    ("Color & Appearance", re.compile(r"\b(color|colour|looks|picture|photo|fade|faded|design)\b|لون|الوان|ألوان|شكل|صورة|بهتان|مختلف", re.I)),
    ("Price & Value", re.compile(r"\b(price|expensive|money|worth|refund|return|overpriced)\b|سعر|غالي|فلوس|يستاهل|استرجاع|قيمة", re.I)),
]


def load_config(config_path: str = "config/config.yaml") -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def classify_issue_type(text: str, sentiment: str) -> str:
    for issue_label, pattern in ISSUE_PATTERNS:
        if pattern.search(text):
            return issue_label
    return "No Specific Issue" if sentiment == "POSITIVE" else "General Feedback"


def predict_batch(texts: list[str], tokenizer, model, device, max_length: int) -> list[tuple[str, float, int]]:
    encoded = tokenizer(
        texts,
        padding=True,
        truncation=True,
        max_length=max_length,
        return_tensors="pt",
    ).to(device)

    with torch.inference_mode():
        outputs = model(**encoded)
        probs = torch.nn.functional.softmax(outputs.logits, dim=-1)
        confidences, pred_ids = torch.max(probs, dim=-1)

    id2label = model.config.id2label
    neg_idx = next((i for i, lbl in id2label.items() if "NEG" in lbl.upper()), 0)
    neu_idx = next((i for i, lbl in id2label.items() if "NEU" in lbl.upper()), 1)
    pos_idx = next((i for i, lbl in id2label.items() if "POS" in lbl.upper()), 2)

    results = []
    for p_vec, pred_id, conf in zip(probs.tolist(), pred_ids.tolist(), confidences.tolist()):
        label = id2label[pred_id].upper()
        if "POS" in label:
            norm_label = "POSITIVE"
        elif "NEG" in label:
            norm_label = "NEGATIVE"
        else:
            norm_label = "NEUTRAL"

        expected_stars = 1.0 * p_vec[neg_idx] + 3.0 * p_vec[neu_idx] + 5.0 * p_vec[pos_idx]
        ai_rating = max(1, min(5, int(round(expected_stars))))
        results.append((norm_label, round(float(conf), 4), ai_rating))

    return results


def run_sentiment_analysis(
    limit: int | None = None,
    config_path: str = "config/config.yaml",
) -> pd.DataFrame:
    config = load_config(config_path)
    paths = config["paths"]
    ai_cfg = config["ai_model"]

    silver_file = os.path.join(paths["silver_dir"], "silver_reviews.csv")
    if not os.path.exists(silver_file):
        raise FileNotFoundError(f"Silver data not found at: {silver_file}")

    os.makedirs(paths["gold_dir"], exist_ok=True)
    gold_output = os.path.join(paths["gold_dir"], "gold_reviews.csv")

    df = pd.read_csv(silver_file, dtype=str)
    valid_silver_ids = set(df["review_id"].dropna())

    processed_ids = set()
    if os.path.exists(gold_output):
        existing_gold = pd.read_csv(gold_output, dtype=str)
        synced_gold = existing_gold[existing_gold["review_id"].isin(valid_silver_ids)].copy()
        if len(synced_gold) != len(existing_gold):
            logger.info(f"Synchronized Gold checkpoint with Silver: {len(existing_gold):,} -> {len(synced_gold):,} rows")
            synced_gold.to_csv(gold_output, index=False, encoding="utf-8-sig")
        processed_ids = set(synced_gold["review_id"].dropna())
        logger.info(f"Found {len(processed_ids):,} already-scored reviews in Gold checkpoint.")

    pending_df = df[~df["review_id"].isin(processed_ids)].copy()

    if limit is not None:
        pending_df = pending_df.head(limit).copy()
        logger.info(f"Running in limited mode: processing {len(pending_df):,} new rows")

    if pending_df.empty:
        logger.info("All Silver reviews are already scored in Gold layer! Skipping model load.")
        return pd.read_csv(gold_output, dtype=str)

    model_name = ai_cfg["sentiment_model"]
    batch_size = int(ai_cfg.get("batch_size", 64))
    max_length = int(ai_cfg.get("max_length", 128))
    checkpoint_every = int(ai_cfg.get("checkpoint_every", 1000))

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    logger.info(f"Loading Hugging Face model '{model_name}' on device: {device}")

    tokenizer = AutoTokenizer.from_pretrained(model_name)
    model = AutoModelForSequenceClassification.from_pretrained(model_name).to(device)
    model.eval()

    total_pending = len(pending_df)
    buffer_rows = []
    failed_rows = []
    processed_count = 0
    start_time = time.time()

    def flush_checkpoint(rows_to_save: list[dict]):
        if not rows_to_save:
            return
        chunk_df = pd.DataFrame(rows_to_save)
        write_header = not os.path.exists(gold_output)
        chunk_df.to_csv(gold_output, mode="a", header=write_header, index=False, encoding="utf-8-sig")

    for start_idx in range(0, total_pending, batch_size):
        batch_df = pending_df.iloc[start_idx : start_idx + batch_size]
        texts = batch_df["review_text"].fillna("").tolist()

        try:
            preds = predict_batch(texts, tokenizer, model, device, max_length)
            batch_results = list(zip(batch_df.to_dict("records"), preds))
        except Exception as batch_err:
            logger.warning(f"Batch failed at index {start_idx} ({batch_err}). Retrying row-by-row...")
            batch_results = []
            for row_dict in batch_df.to_dict("records"):
                try:
                    single_pred = predict_batch([str(row_dict["review_text"])], tokenizer, model, device, max_length)[0]
                    batch_results.append((row_dict, single_pred))
                except Exception as row_err:
                    row_dict["failure_reason"] = f"ai_inference_error: {row_err}"
                    failed_rows.append(row_dict)

        processed_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        for row_dict, (sentiment, confidence, ai_rating) in batch_results:
            row_dict["sentiment"] = sentiment
            row_dict["confidence"] = confidence
            row_dict["ai_rating"] = ai_rating
            row_dict["issue_type"] = classify_issue_type(str(row_dict["review_text"]), sentiment)
            row_dict["_processed_at"] = processed_at
            buffer_rows.append(row_dict)

        processed_count += len(batch_df)

        if len(buffer_rows) >= checkpoint_every:
            flush_checkpoint(buffer_rows)
            buffer_rows.clear()
            elapsed = time.time() - start_time
            rate = processed_count / elapsed if elapsed > 0 else 0
            eta_min = ((total_pending - processed_count) / rate) / 60 if rate > 0 else 0
            logger.info(
                f"Progress: {processed_count:,}/{total_pending:,} ({processed_count/total_pending*100:.1f}%) | "
                f"Speed: {rate:.1f} rows/s | ETA: {eta_min:.1f} min"
            )

    if buffer_rows:
        flush_checkpoint(buffer_rows)
        buffer_rows.clear()

    if failed_rows:
        os.makedirs(paths["failed_dir"], exist_ok=True)
        failed_output = os.path.join(paths["failed_dir"], "failed_ai_inference.csv")
        pd.DataFrame(failed_rows).to_csv(failed_output, index=False, encoding="utf-8-sig")
        logger.warning(f"Saved {len(failed_rows):,} failed AI inference records to {failed_output}")

    final_gold = pd.read_csv(gold_output, dtype=str)
    sentiment_dist = final_gold["sentiment"].value_counts().to_dict()
    logger.info(
        f"AI Enrichment completed! Total Gold records: {len(final_gold):,} | Sentiment distribution: {sentiment_dist}"
    )
    return final_gold


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Hugging Face Sentiment Analysis on Silver reviews.")
    parser.add_argument("--limit", type=int, default=None, help="Process only N new rows for quick testing.")
    args = parser.parse_args()
    run_sentiment_analysis(limit=args.limit)
