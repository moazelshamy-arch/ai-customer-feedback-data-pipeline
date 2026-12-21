from __future__ import annotations

import copy
import csv
import json
import os
import sys
import tempfile
from typing import Any

import pandas as pd
import yaml

from src.utils.logger import get_logger

_csv_limit = sys.maxsize
while True:
    try:
        csv.field_size_limit(_csv_limit)
        break
    except OverflowError:
        _csv_limit //= 10

DEFAULT_CONFIG: dict[str, Any] = {
    "paths": {
        "raw_dir": "data/raw/",
        "bronze_dir": "data/bronze/",
        "silver_dir": "data/silver/",
        "gold_dir": "data/gold/",
        "failed_dir": "data/failed/",
        "state_dir": "data/state/",
        "logs_dir": "logs/",
    },
    "schema_defaults": {
        "category": "Fashion",
        "default_source": "Kaggle_Real",
        "min_text_length": 3,
    },
    "pipeline": {
        "batch_size": 100,
        "loop_demo": False,
    },
    "ai_model": {
        "sentiment_model": "cardiffnlp/twitter-xlm-roberta-base-sentiment",
        "batch_size": 64,
        "max_length": 128,
        "checkpoint_every": 1000,
    },
    "database": {
        "schema_path": "sql/warehouse_schema.sql",
        "views_path": "sql/aggregations.sql",
        "chunk_size": 2500,
    },
}


def load_config(config_path: str = "config/config.yaml") -> dict[str, Any]:
    config = copy.deepcopy(DEFAULT_CONFIG)
    if os.path.exists(config_path):
        with open(config_path, "r", encoding="utf-8") as f:
            loaded = yaml.safe_load(f) or {}
        if not isinstance(loaded, dict):
            raise ValueError(f"Invalid YAML structure in {config_path}: expected mapping.")
        for section, values in loaded.items():
            if isinstance(values, dict) and isinstance(config.get(section), dict):
                config[section].update(values)
            else:
                config[section] = values
    return config


def truncate_utf16(val: Any, max_bytes: int = 500, default: str | None = None) -> str | None:
    if val is None or pd.isna(val):
        return default
    txt = str(val).strip()
    if not txt:
        return default
    safe_bytes = max(0, max_bytes - (max_bytes % 2))
    truncated = txt.encode("utf-16-le")[:safe_bytes].decode("utf-16-le", errors="ignore").strip()
    return truncated if truncated else default


def atomic_write_csv(
    df: pd.DataFrame,
    path: str,
    index: bool = False,
    encoding: str = "utf-8-sig",
) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp_", suffix=".csv", dir=parent)
    os.close(fd)
    try:
        df.to_csv(tmp_path, index=index, encoding=encoding)
        os.replace(tmp_path, path)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def atomic_write_json(data: dict[str, Any], path: str) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp_", suffix=".json", dir=parent)
    os.close(fd)
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def setup_logger(name: str, log_dir: str | None = None):
    """Backward-compatible alias: modules import setup_logger from here."""
    return get_logger(name, log_dir or "logs")


def count_csv_rows(path: str) -> int:
    if not os.path.exists(path):
        return 0
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header is None:
            return 0
        return sum(1 for _ in reader)
