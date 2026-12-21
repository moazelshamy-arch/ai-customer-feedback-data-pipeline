"""Azure SQL / SQL Server connectivity, schema runner, and Star Schema MERGE loader.

Preserves backward-compatible public API:
- truncate_utf16
- load_config
- get_sql_engine (alias: get_engine)
- wait_for_azure_db
- execute_sql_script
- load_warehouse_to_sql
"""

from __future__ import annotations

import logging
import os
import random
import re
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import quote_plus

import pandas as pd
import yaml
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from src.utils.common import load_config, truncate_utf16

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    def load_dotenv(*args: Any, **kwargs: Any) -> bool:
        return False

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


_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")
_GO_SPLIT_RE = re.compile(r"^\s*GO(?:\s+\d+)?\s*(?:--.*)?$", re.IGNORECASE | re.MULTILINE)
_TRANSIENT_MARKERS = (
    "40613",  # Database unavailable / Azure SQL Auto-Pause waking up
    "40197",  # Service error processing request
    "40501",  # Service busy
    "49918",  # Cannot process request; not enough resources
    "40540",  # Transient resource error
    "hyt00",  # Login/Query timeout expired
    "08s01",  # Communication link failure
    "08001",  # Unable to connect
    "paused",
    "timeout",
    "temporarily unavailable",
)


def _expand_env_values(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _expand_env_values(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_expand_env_values(v) for v in obj]
    if isinstance(obj, str):
        def _repl(match: re.Match[str]) -> str:
            key, default = match.group(1), match.group(2)
            val = os.getenv(key)
            if val is not None and val != "":
                return val
            return default if default is not None else match.group(0)
        return _ENV_PATTERN.sub(_repl, obj)
    return obj


def _load_db_settings(db_config_path: str = "config/database.yaml") -> Dict[str, Any]:
    load_dotenv(override=False)
    yaml_cfg: Dict[str, Any] = {}
    path = Path(db_config_path)
    if path.exists():
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        if isinstance(raw, dict):
            expanded = _expand_env_values(raw)
            section = expanded.get("database") or expanded.get("azure_sql") or expanded.get("sql_server") or expanded
            if isinstance(section, dict):
                yaml_cfg = section

    def _pick(env_key: str, *yaml_keys: str, default: str = "") -> str:
        env_val = os.getenv(env_key)
        if env_val is not None and env_val.strip() != "":
            return env_val.strip()
        for yk in yaml_keys:
            yv = yaml_cfg.get(yk)
            if yv is not None and str(yv).strip() != "":
                return str(yv).strip()
        return default

    return {
        "database_url": _pick("DATABASE_URL", "url", "database_url"),
        "server": _pick("DB_SERVER", "server", "host"),
        "port": _pick("DB_PORT", "port", default="1433"),
        "database": _pick("DB_NAME", "database", "name"),
        "username": _pick("DB_USER", "username", "user"),
        "password": _pick("DB_PASSWORD", "password"),
        "driver": _pick("DB_DRIVER", "driver", default="ODBC Driver 18 for SQL Server"),
        "encrypt": _pick("DB_ENCRYPT", "encrypt", default="yes"),
        "trust_server_certificate": _pick("DB_TRUST_SERVER_CERT", "trust_server_certificate", default="no"),
        "connection_timeout": _pick("DB_TIMEOUT", "timeout", "connection_timeout", default="30"),
    }


def _build_connection_url(db_config_path: str = "config/database.yaml") -> str:
    cfg = _load_db_settings(db_config_path)
    if cfg["database_url"] and not cfg["server"]:
        if _ENV_PATTERN.search(cfg["database_url"]):
            raise ValueError(f"Unresolved environment placeholder in DATABASE_URL: {cfg['database_url']}")
        return cfg["database_url"]

    required = ["server", "database", "username", "password"]
    missing = [k for k in required if not cfg[k]]
    unresolved = [k for k in required if cfg[k] and _ENV_PATTERN.search(cfg[k])]
    if missing or unresolved:
        parts = []
        if missing:
            parts.append(f"missing={missing}")
        if unresolved:
            parts.append(f"unresolved_placeholders={unresolved}")
        raise ValueError("Database configuration incomplete (" + ", ".join(parts) + "). Check .env / config/database.yaml.")

    odbc_parts = [
        f"DRIVER={{{cfg['driver']}}}",
        f"SERVER={cfg['server']},{cfg['port']}",
        f"DATABASE={cfg['database']}",
        f"UID={cfg['username']}",
        f"PWD={cfg['password']}",
        f"Encrypt={cfg['encrypt']}",
        f"TrustServerCertificate={cfg['trust_server_certificate']}",
        f"Connection Timeout={cfg['connection_timeout']}",
    ]
    odbc_str = ";".join(odbc_parts)
    return f"mssql+pyodbc:///?odbc_connect={quote_plus(odbc_str)}"


def get_sql_engine(
    db_config_path: str = "config/database.yaml",
    connection_url: Optional[str] = None,
    pool_pre_ping: bool = True,
    pool_recycle: int = 1800,
) -> Engine:
    url = connection_url or _build_connection_url(db_config_path)
    return create_engine(
        url,
        pool_pre_ping=pool_pre_ping,
        pool_recycle=pool_recycle,
        future=True,
    )


get_engine = get_sql_engine


def wait_for_azure_db(
    engine: Engine,
    max_retries: int = 8,
    base_delay: float = 5.0,
    max_delay: float = 45.0,
    logger: Optional[logging.Logger] = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> bool:
    log = logger or setup_logger("database")
    last_exc: Optional[Exception] = None

    for attempt in range(1, max(1, max_retries) + 1):
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            if attempt > 1:
                log.info("Azure SQL responded on attempt %d/%d.", attempt, max_retries)
            return True
        except Exception as exc:
            last_exc = exc
            msg = str(exc).lower()
            is_transient = any(marker in msg for marker in _TRANSIENT_MARKERS)
            if attempt >= max_retries or not is_transient:
                log.error(
                    "Database check failed on attempt %d/%d (transient=%s): %s",
                    attempt,
                    max_retries,
                    is_transient,
                    exc,
                )
                break
            delay = min(max_delay, base_delay * (2 ** (attempt - 1))) + random.uniform(0.0, 1.0)
            log.warning(
                "Azure SQL not ready yet (attempt %d/%d, likely waking from Auto-Pause). Retrying in %.1fs... (%s)",
                attempt,
                max_retries,
                delay,
                str(exc).splitlines()[0][:180],
            )
            sleep_fn(delay)

    raise RuntimeError(f"Failed to connect to Azure SQL after {max_retries} attempts: {last_exc}") from last_exc


def split_sql_batches(sql_text: str) -> List[str]:
    cleaned = sql_text.lstrip("\ufeff")
    parts = _GO_SPLIT_RE.split(cleaned)
    batches: List[str] = []
    for part in parts:
        without_blocks = re.sub(r"/\*.*?\*/", "", part, flags=re.DOTALL)
        non_comment = "\n".join(
            line for line in without_blocks.splitlines()
            if line.strip() and not line.strip().startswith("--")
        ).strip()
        if non_comment:
            batches.append(part.strip())
    return batches


def execute_sql_script(
    engine: Engine,
    script_path: str | Path,
    logger: Optional[logging.Logger] = None,
) -> int:
    log = logger or setup_logger("database")
    path = Path(script_path)
    if not path.exists():
        raise FileNotFoundError(f"SQL script not found: {path}")

    batches = split_sql_batches(path.read_text(encoding="utf-8-sig"))
    if not batches:
        log.warning("SQL script contains 0 executable batches: %s", path)
        return 0

    for idx, batch in enumerate(batches, start=1):
        try:
            with engine.begin() as conn:
                conn.execute(text(batch))
        except Exception as exc:
            preview = " ".join(batch.splitlines()[:3])[:180]
            raise RuntimeError(f"SQL script '{path.name}' failed at batch {idx}/{len(batches)} ({preview}): {exc}") from exc

    log.info("Executed SQL script '%s' (%d batch(es)).", path.name, len(batches))
    return len(batches)


def _safe_truncate(value: Any, max_bytes: int, default: str = "") -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return default
    try:
        res = truncate_utf16(value, max_bytes)
    except TypeError:
        res = str(value)[: max_bytes // 2]
    if res is None:
        return default
    out = str(res)
    return out if out and out.lower() != "nan" else default


def _clean_nullable_int(value: Any, min_val: Optional[int] = None, max_val: Optional[int] = None) -> Optional[int]:
    if value is None or pd.isna(value):
        return None
    s = str(value).strip()
    if not s or s.lower() in {"nan", "none", "<na>"}:
        return None
    try:
        num = int(round(float(s)))
    except ValueError:
        return None
    if min_val is not None and num < min_val:
        num = min_val
    if max_val is not None and num > max_val:
        num = max_val
    return num


def _clean_nullable_float(value: Any, min_val: Optional[float] = None, max_val: Optional[float] = None, ndigits: int = 4) -> Optional[float]:
    if value is None or pd.isna(value):
        return None
    s = str(value).strip()
    if not s or s.lower() in {"nan", "none", "<na>"}:
        return None
    try:
        num = float(s)
    except ValueError:
        return None
    if min_val is not None and num < min_val:
        num = min_val
    if max_val is not None and num > max_val:
        num = max_val
    return round(num, ndigits)


def _clean_bit(value: Any) -> int:
    if value is None or pd.isna(value):
        return 0
    return 1 if str(value).strip().lower() in {"1", "true", "yes", "y", "1.0"} else 0


def prepare_warehouse_frames(
    warehouse_dir: str | Path,
    logger: Optional[logging.Logger] = None,
) -> Dict[str, List[Dict[str, Any]]]:
    log = logger or setup_logger("database")
    wh = Path(warehouse_dir)
    p_path = wh / "dim_product.csv"
    d_path = wh / "dim_date.csv"
    f_path = wh / "fact_customer_feedback.csv"

    for req in (p_path, d_path, f_path):
        if not req.exists():
            raise FileNotFoundError(f"Missing warehouse CSV: {req}")

    dim_p = pd.read_csv(p_path, dtype=str, encoding="utf-8-sig")
    dim_d = pd.read_csv(d_path, dtype=str, encoding="utf-8-sig")
    fact = pd.read_csv(f_path, dtype=str, encoding="utf-8-sig")

    # 1. Dim_Product rows (deduplicated by product_id)
    local_key_to_pid: Dict[str, str] = {}
    product_rows: List[Dict[str, Any]] = []
    seen_pids: set[str] = set()
    for rec in dim_p.to_dict(orient="records"):
        pid = _safe_truncate(rec.get("product_id"), 200, "").strip()
        if not pid:
            continue
        lkey = str(rec.get("product_key", "")).strip()
        if lkey:
            local_key_to_pid[lkey] = pid
        if pid in seen_pids:
            continue
        seen_pids.add(pid)
        pname = _safe_truncate(rec.get("product_name"), 500, f"Product_{pid}").strip() or f"Product_{pid}"
        cat = _safe_truncate(rec.get("category"), 200, "Uncategorized").strip() or "Uncategorized"
        product_rows.append(
            {
                "product_id": pid,
                "product_name": pname,
                "category": cat,
            }
        )

    # 2. Dim_Date rows (rename year/quarter/month/day -> *_num safely)
    rename_map = {"year": "year_num", "quarter": "quarter_num", "month": "month_num", "day": "day_num"}
    dim_d = dim_d.rename(columns={k: v for k, v in rename_map.items() if k in dim_d.columns and v not in dim_d.columns})
    date_rows: List[Dict[str, Any]] = []
    seen_dkeys: set[int] = set()
    for rec in dim_d.to_dict(orient="records"):
        dkey = _clean_nullable_int(rec.get("date_key"))
        if dkey is None or dkey in seen_dkeys:
            continue
        ts = pd.to_datetime(rec.get("full_date"), errors="coerce")
        if pd.isna(ts):
            continue
        seen_dkeys.add(dkey)
        dow = _clean_nullable_int(rec.get("day_of_week"), 1, 7)
        if dow is None:
            dow = int(ts.isoweekday())
        is_wknd = _clean_bit(rec.get("is_weekend")) if "is_weekend" in rec and str(rec.get("is_weekend", "")).strip() != "" else (1 if dow >= 6 else 0)
        date_rows.append(
            {
                "date_key": dkey,
                "full_date": ts.strftime("%Y-%m-%d"),
                "year_num": _clean_nullable_int(rec.get("year_num")) or int(ts.year),
                "quarter_num": _clean_nullable_int(rec.get("quarter_num"), 1, 4) or int((ts.month - 1) // 3 + 1),
                "month_num": _clean_nullable_int(rec.get("month_num"), 1, 12) or int(ts.month),
                "month_name": _safe_truncate(rec.get("month_name"), 40, ts.strftime("%B")),
                "day_num": _clean_nullable_int(rec.get("day_num"), 1, 31) or int(ts.day),
                "day_name": _safe_truncate(rec.get("day_name"), 40, ts.strftime("%A")),
                "day_of_week": dow,
                "is_weekend": is_wknd,
            }
        )

    # 3. Fact_Customer_Feedback rows (remap local product_key -> product_id)
    fact_rows: List[Dict[str, Any]] = []
    seen_rids: set[str] = set()
    skipped_orphans = 0
    for rec in fact.to_dict(orient="records"):
        rid = _safe_truncate(rec.get("review_id"), 200, "").strip()
        if not rid or rid in seen_rids:
            continue
        pid = _safe_truncate(rec.get("product_id"), 200, "").strip()
        if not pid:
            lkey = str(rec.get("product_key", "")).strip()
            pid = local_key_to_pid.get(lkey, "")
        dkey = _clean_nullable_int(rec.get("date_key"))
        if not pid or dkey is None or dkey not in seen_dkeys:
            skipped_orphans += 1
            continue
        seen_rids.add(rid)
        sent = _safe_truncate(rec.get("sentiment"), 40, "NEUTRAL").strip().upper()
        if sent not in {"POSITIVE", "NEUTRAL", "NEGATIVE"}:
            sent = "NEUTRAL"
        fact_rows.append(
            {
                "review_id": rid,
                "product_id": pid,
                "date_key": dkey,
                "has_original_date": _clean_bit(rec.get("has_original_date")),
                "review_title": _safe_truncate(rec.get("review_title"), 500, ""),
                "review_text": _safe_truncate(rec.get("review_text"), 4000, ""),
                "language": _safe_truncate(rec.get("language"), 40, "unknown").lower(),
                "rating": _clean_nullable_int(rec.get("rating"), 1, 5),
                "ai_rating": _clean_nullable_int(rec.get("ai_rating"), 1, 5),
                "sentiment": sent,
                "confidence": _clean_nullable_float(rec.get("confidence"), 0.0, 1.0, 4),
                "issue_type": _safe_truncate(rec.get("issue_type"), 100, "General"),
                "source": _safe_truncate(rec.get("source"), 100, "unknown"),
            }
        )

    if skipped_orphans:
        log.warning("Skipped %d fact row(s) with missing product_id or date_key mapping.", skipped_orphans)

    return {
        "dim_product": product_rows,
        "dim_date": date_rows,
        "fact": fact_rows,
    }


def _get_table_columns(conn: Any, table_name: str) -> set[str]:
    rows = conn.execute(
        text(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = :tbl"
        ),
        {"tbl": table_name},
    ).fetchall()
    return {str(r[0]).lower() for r in rows}


def _batched_insert(conn: Any, sql_stmt: str, rows: List[Dict[str, Any]], batch_size: int) -> None:
    if not rows:
        return
    stmt = text(sql_stmt)
    for start in range(0, len(rows), max(1, batch_size)):
        conn.execute(stmt, rows[start : start + batch_size])


def load_warehouse_to_sql(
    engine: Optional[Engine] = None,
    config_path: str = "config/config.yaml",
    warehouse_dir: Optional[str | Path] = None,
    db_config_path: str = "config/database.yaml",
    batch_size: int = 1000,
) -> Dict[str, int]:
    cfg = load_config(config_path)
    paths = cfg.get("paths", {})
    gold_dir = Path(paths.get("gold_dir", "data/gold"))
    wh_dir = Path(warehouse_dir or paths.get("warehouse_dir") or (gold_dir / "warehouse_tables"))
    logger = setup_logger("database", paths.get("logs_dir", "logs"))

    payload = prepare_warehouse_frames(wh_dir, logger=logger)
    p_rows = payload["dim_product"]
    d_rows = payload["dim_date"]
    f_rows = payload["fact"]

    if not p_rows and not d_rows and not f_rows:
        logger.info("Warehouse load skipped: 0 rows found in %s", wh_dir)
        return {"dim_product": 0, "dim_date": 0, "fact": 0}

    owns_engine = engine is None
    if engine is None:
        engine = get_sql_engine(db_config_path=db_config_path)

    try:
        wait_for_azure_db(engine, logger=logger)

        with engine.begin() as conn:
            date_cols = _get_table_columns(conn, "Dim_Date")
            fact_cols = _get_table_columns(conn, "Fact_Customer_Feedback")
            has_extended_date = {"day_num", "day_name", "day_of_week", "is_weekend"}.issubset(date_cols)
            has_review_text = "review_text" in fact_cols
            is_prod_identity = bool(
                conn.execute(
                    text("SELECT COLUMNPROPERTY(OBJECT_ID(N'dbo.Dim_Product'), N'product_key', 'IsIdentity')")
                ).scalar()
            )

            # Stage & MERGE Dim_Product (never overwrite real name/category with placeholders)
            conn.execute(text("""
                IF OBJECT_ID(N'tempdb..#stg_dim_product', N'U') IS NOT NULL DROP TABLE #stg_dim_product;
                CREATE TABLE #stg_dim_product (
                    product_id   NVARCHAR(100) NOT NULL PRIMARY KEY,
                    product_name NVARCHAR(250) NOT NULL,
                    category     NVARCHAR(100) NOT NULL
                );
            """))
            _batched_insert(
                conn,
                "INSERT INTO #stg_dim_product (product_id, product_name, category) "
                "VALUES (:product_id, :product_name, :category)",
                p_rows,
                batch_size,
            )

            if is_prod_identity:
                conn.execute(text("""
                    MERGE dbo.Dim_Product WITH (HOLDLOCK) AS t
                    USING #stg_dim_product AS s
                        ON t.product_id = s.product_id
                    WHEN MATCHED THEN
                        UPDATE SET
                            t.product_name = CASE
                                WHEN s.product_name NOT LIKE N'Product_%' AND LEN(LTRIM(RTRIM(s.product_name))) > 0
                                    THEN s.product_name
                                ELSE t.product_name
                            END,
                            t.category = CASE
                                WHEN LOWER(s.category) NOT IN (N'unknown', N'uncategorized', N'')
                                    THEN s.category
                                ELSE t.category
                            END
                    WHEN NOT MATCHED THEN
                        INSERT (product_id, product_name, category)
                        VALUES (s.product_id, s.product_name, s.category);
                """))
            else:
                conn.execute(text("""
                    DECLARE @max_pk INT = ISNULL((SELECT MAX(product_key) FROM dbo.Dim_Product WITH (UPDLOCK, HOLDLOCK)), 0);
                    INSERT INTO dbo.Dim_Product (product_key, product_id, product_name, category)
                    SELECT
                        @max_pk + ROW_NUMBER() OVER (ORDER BY s.product_id),
                        s.product_id,
                        s.product_name,
                        s.category
                    FROM #stg_dim_product AS s
                    WHERE NOT EXISTS (
                        SELECT 1 FROM dbo.Dim_Product AS t WHERE t.product_id = s.product_id
                    );
                    UPDATE t
                    SET
                        t.product_name = CASE
                            WHEN s.product_name NOT LIKE N'Product_%' AND LEN(LTRIM(RTRIM(s.product_name))) > 0
                                THEN s.product_name
                            ELSE t.product_name
                        END,
                        t.category = CASE
                            WHEN LOWER(s.category) NOT IN (N'unknown', N'uncategorized', N'')
                                THEN s.category
                            ELSE t.category
                        END
                    FROM dbo.Dim_Product AS t
                    INNER JOIN #stg_dim_product AS s ON t.product_id = s.product_id;
                """))

            # Stage & MERGE Dim_Date
            conn.execute(text("""
                IF OBJECT_ID(N'tempdb..#stg_dim_date', N'U') IS NOT NULL DROP TABLE #stg_dim_date;
                CREATE TABLE #stg_dim_date (
                    date_key     INT          NOT NULL PRIMARY KEY,
                    full_date    DATE         NOT NULL,
                    year_num     INT          NOT NULL,
                    quarter_num  INT          NOT NULL,
                    month_num    INT          NOT NULL,
                    month_name   NVARCHAR(20) NOT NULL,
                    day_num      INT          NOT NULL,
                    day_name     NVARCHAR(20) NOT NULL,
                    day_of_week  TINYINT      NOT NULL,
                    is_weekend   BIT          NOT NULL
                );
            """))
            _batched_insert(
                conn,
                "INSERT INTO #stg_dim_date "
                "(date_key, full_date, year_num, quarter_num, month_num, month_name, day_num, day_name, day_of_week, is_weekend) "
                "VALUES (:date_key, :full_date, :year_num, :quarter_num, :month_num, :month_name, :day_num, :day_name, :day_of_week, :is_weekend)",
                d_rows,
                batch_size,
            )

            if has_extended_date:
                conn.execute(text("""
                    MERGE dbo.Dim_Date WITH (HOLDLOCK) AS t
                    USING #stg_dim_date AS s
                        ON t.date_key = s.date_key
                    WHEN MATCHED THEN
                        UPDATE SET
                            t.full_date = s.full_date,
                            t.year_num = s.year_num,
                            t.quarter_num = s.quarter_num,
                            t.month_num = s.month_num,
                            t.month_name = s.month_name,
                            t.day_num = s.day_num,
                            t.day_name = s.day_name,
                            t.day_of_week = s.day_of_week,
                            t.is_weekend = s.is_weekend
                    WHEN NOT MATCHED THEN
                        INSERT (date_key, full_date, year_num, quarter_num, month_num, month_name, day_num, day_name, day_of_week, is_weekend)
                        VALUES (s.date_key, s.full_date, s.year_num, s.quarter_num, s.month_num, s.month_name, s.day_num, s.day_name, s.day_of_week, s.is_weekend);
                """))
            else:
                conn.execute(text("""
                    MERGE dbo.Dim_Date WITH (HOLDLOCK) AS t
                    USING #stg_dim_date AS s
                        ON t.date_key = s.date_key
                    WHEN MATCHED THEN
                        UPDATE SET
                            t.full_date = s.full_date,
                            t.year_num = s.year_num,
                            t.quarter_num = s.quarter_num,
                            t.month_num = s.month_num,
                            t.month_name = s.month_name
                    WHEN NOT MATCHED THEN
                        INSERT (date_key, full_date, year_num, quarter_num, month_num, month_name)
                        VALUES (s.date_key, s.full_date, s.year_num, s.quarter_num, s.month_num, s.month_name);
                """))

            # Stage & MERGE Fact_Customer_Feedback (resolving product_key via dbo.Dim_Product.product_id)
            conn.execute(text("""
                IF OBJECT_ID(N'tempdb..#stg_fact_feedback', N'U') IS NOT NULL DROP TABLE #stg_fact_feedback;
                CREATE TABLE #stg_fact_feedback (
                    review_id          NVARCHAR(100)   NOT NULL PRIMARY KEY,
                    product_id         NVARCHAR(100)   NOT NULL,
                    date_key           INT             NOT NULL,
                    has_original_date  BIT             NOT NULL,
                    review_title       NVARCHAR(250)   NULL,
                    review_text        NVARCHAR(2000)  NULL,
                    language           NVARCHAR(20)    NULL,
                    rating             TINYINT         NULL,
                    ai_rating          TINYINT         NULL,
                    sentiment          NVARCHAR(20)    NOT NULL,
                    confidence         DECIMAL(5,4)    NULL,
                    issue_type         NVARCHAR(50)    NULL,
                    source             NVARCHAR(50)    NULL
                );
            """))
            _batched_insert(
                conn,
                "INSERT INTO #stg_fact_feedback "
                "(review_id, product_id, date_key, has_original_date, review_title, review_text, language, rating, ai_rating, sentiment, confidence, issue_type, source) "
                "VALUES (:review_id, :product_id, :date_key, :has_original_date, :review_title, :review_text, :language, :rating, :ai_rating, :sentiment, :confidence, :issue_type, :source)",
                f_rows,
                batch_size,
            )

            if has_review_text:
                conn.execute(text("""
                    MERGE dbo.Fact_Customer_Feedback WITH (HOLDLOCK) AS t
                    USING (
                        SELECT
                            s.review_id,
                            p.product_key,
                            s.date_key,
                            s.has_original_date,
                            s.review_title,
                            s.review_text,
                            s.language,
                            s.rating,
                            s.ai_rating,
                            s.sentiment,
                            s.confidence,
                            s.issue_type,
                            s.source
                        FROM #stg_fact_feedback AS s
                        INNER JOIN dbo.Dim_Product AS p ON s.product_id = p.product_id
                        INNER JOIN dbo.Dim_Date AS d ON s.date_key = d.date_key
                    ) AS src
                        ON t.review_id = src.review_id
                    WHEN MATCHED THEN
                        UPDATE SET
                            t.product_key = src.product_key,
                            t.date_key = src.date_key,
                            t.has_original_date = src.has_original_date,
                            t.review_title = src.review_title,
                            t.review_text = src.review_text,
                            t.language = src.language,
                            t.rating = src.rating,
                            t.ai_rating = src.ai_rating,
                            t.sentiment = src.sentiment,
                            t.confidence = src.confidence,
                            t.issue_type = src.issue_type,
                            t.source = src.source,
                            t._processed_at = SYSUTCDATETIME()
                    WHEN NOT MATCHED THEN
                        INSERT (review_id, product_key, date_key, has_original_date, review_title, review_text, language, rating, ai_rating, sentiment, confidence, issue_type, source, _processed_at)
                        VALUES (src.review_id, src.product_key, src.date_key, src.has_original_date, src.review_title, src.review_text, src.language, src.rating, src.ai_rating, src.sentiment, src.confidence, src.issue_type, src.source, SYSUTCDATETIME());
                """))
            else:
                conn.execute(text("""
                    MERGE dbo.Fact_Customer_Feedback WITH (HOLDLOCK) AS t
                    USING (
                        SELECT
                            s.review_id,
                            p.product_key,
                            s.date_key,
                            s.has_original_date,
                            s.review_title,
                            s.language,
                            s.rating,
                            s.ai_rating,
                            s.sentiment,
                            s.confidence,
                            s.issue_type,
                            s.source
                        FROM #stg_fact_feedback AS s
                        INNER JOIN dbo.Dim_Product AS p ON s.product_id = p.product_id
                        INNER JOIN dbo.Dim_Date AS d ON s.date_key = d.date_key
                    ) AS src
                        ON t.review_id = src.review_id
                    WHEN MATCHED THEN
                        UPDATE SET
                            t.product_key = src.product_key,
                            t.date_key = src.date_key,
                            t.has_original_date = src.has_original_date,
                            t.review_title = src.review_title,
                            t.language = src.language,
                            t.rating = src.rating,
                            t.ai_rating = src.ai_rating,
                            t.sentiment = src.sentiment,
                            t.confidence = src.confidence,
                            t.issue_type = src.issue_type,
                            t.source = src.source,
                            t._processed_at = SYSUTCDATETIME()
                    WHEN NOT MATCHED THEN
                        INSERT (review_id, product_key, date_key, has_original_date, review_title, language, rating, ai_rating, sentiment, confidence, issue_type, source, _processed_at)
                        VALUES (src.review_id, src.product_key, src.date_key, src.has_original_date, src.review_title, src.language, src.rating, src.ai_rating, src.sentiment, src.confidence, src.issue_type, src.source, SYSUTCDATETIME());
                """))

        counts = {
            "dim_product": len(p_rows),
            "dim_date": len(d_rows),
            "fact": len(f_rows),
        }
        logger.info("Warehouse MERGE completed -> %s", counts)
        return counts
    finally:
        if owns_engine:
            engine.dispose()


def init_database(
    config_path: str = "config/config.yaml",
    db_config_path: str = "config/database.yaml",
    engine: Optional[Engine] = None,
) -> Dict[str, int]:
    """Deploy warehouse schema, monitoring schema, then analytical views.

    All scripts are idempotent (IF NOT EXISTS / CREATE OR ALTER) and never drop data.
    """
    cfg = load_config(config_path)
    db_cfg = cfg.get("database", {})
    paths = cfg.get("paths", {})
    logger = setup_logger("database", paths.get("logs_dir", "logs"))

    schema_path = Path(db_cfg.get("schema_path", "sql/warehouse_schema.sql"))
    views_path = Path(db_cfg.get("views_path", "sql/aggregations.sql"))
    monitoring_path = Path(db_cfg.get("monitoring_schema_path", schema_path.parent / "monitoring_schema.sql"))

    owns_engine = engine is None
    if engine is None:
        engine = get_sql_engine(db_config_path=db_config_path)

    try:
        wait_for_azure_db(engine, logger=logger)
        executed: Dict[str, int] = {}
        for label, script in (
            ("warehouse_schema", schema_path),
            ("monitoring_schema", monitoring_path),
            ("views", views_path),
        ):
            executed[label] = execute_sql_script(engine, script, logger=logger)
        return executed
    finally:
        if owns_engine:
            engine.dispose()


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(
        description="Deploy Azure SQL schema, monitoring tables and views (idempotent), then load the warehouse CSVs. Use --init-only to skip the load."
    )
    parser.add_argument("--config", default="config/config.yaml", help="Path to YAML pipeline config")
    parser.add_argument("--db-config", default="config/database.yaml", help="Path to optional database YAML")
    parser.add_argument("--init-only", action="store_true", help="Only deploy schema/views; do not load the warehouse CSVs")
    args = parser.parse_args()

    print("Deployed batches:", init_database(config_path=args.config, db_config_path=args.db_config))
    if not args.init_only:
        print("Loaded rows:", load_warehouse_to_sql(config_path=args.config, db_config_path=args.db_config))


if __name__ == "__main__":
    main()
