"""Smoke tests: run with `python -m pytest tests/test_smoke.py -q` from the repo root."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.database.connection import split_sql_batches  # noqa: E402
from src.utils.common import setup_logger  # noqa: E402


def test_setup_logger_is_available_and_usable(tmp_path):
    logger = setup_logger("smoke_test_logger", str(tmp_path))
    logger.info("hello")
    assert logger.name == "smoke_test_logger"


def test_split_sql_batches_splits_on_go_and_skips_comment_only_batches():
    sql = "SELECT 1;\nGO\n-- only a comment\nGO\nSELECT 2;\n"
    assert split_sql_batches(sql) == ["SELECT 1;", "SELECT 2;"]


def test_repo_sql_scripts_contain_executable_batches():
    for name in ("warehouse_schema.sql", "monitoring_schema.sql", "aggregations.sql"):
        text = (ROOT / "sql" / name).read_text(encoding="utf-8-sig")
        assert len(split_sql_batches(text)) >= 1, name
