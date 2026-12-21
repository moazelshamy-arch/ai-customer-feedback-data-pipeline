"""Pipeline observability, telemetry recording, error auditing, and Azure SQL upload.

Public API:
- record_stage_telemetry
- collect_stage_telemetry
- analyze_data_quality_errors
- build_hourly_throughput
- upload_monitoring_to_azure_sql
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.database.connection import execute_sql_script, get_sql_engine, truncate_utf16, wait_for_azure_db
from src.utils.common import load_config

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


TELEMETRY_FILENAME = "pipeline_telemetry.jsonl"
RUN_COLS = [
    "run_id",
    "stage_order",
    "stage_name",
    "started_at",
    "ended_at",
    "duration_seconds",
    "records_in",
    "records_out",
    "records_dropped",
    "status",
    "run_day_of_week",
    "run_hour",
]
ERROR_COLS = [
    "snapshot_date",
    "stage_name",
    "error_category",
    "raw_failure_code",
    "error_count",
    "day_of_week",
    "hour_of_day",
]
THROUGHPUT_COLS = [
    "activity_date",
    "day_of_week",
    "hour_of_day",
    "layer_name",
    "records_processed",
]

_DAY_NAMES = {1: "Monday", 2: "Tuesday", 3: "Wednesday", 4: "Thursday", 5: "Friday", 6: "Saturday", 7: "Sunday"}
_NUMERIC_SQL_TYPES = {"tinyint", "smallint", "int", "bigint", "numeric", "decimal"}


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _safe_str(val: Any, max_bytes: int, default: str = "") -> str:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return default
    try:
        res = truncate_utf16(str(val), max_bytes)
    except TypeError:
        res = str(val)[: max_bytes // 2]
    out = "" if res is None else str(res).strip()
    return out if out and out.lower() not in {"nan", "none"} else default


def _format_dow_for_sql(dow_value: Any, is_numeric_col: bool) -> Any:
    if dow_value is None or (isinstance(dow_value, float) and pd.isna(dow_value)):
        return 1 if is_numeric_col else "Monday"
    if isinstance(dow_value, (int, float)) or str(dow_value).strip().isdigit():
        num = max(1, min(7, int(float(dow_value))))
        return num if is_numeric_col else _DAY_NAMES.get(num, "Monday")
    name = str(dow_value).strip()
    if is_numeric_col:
        for num, full in _DAY_NAMES.items():
            if full.lower().startswith(name.lower()[:3]):
                return num
        return 1
    return name[:20]


def _get_table_column_types(conn: Any, table_name: str) -> Dict[str, str]:
    rows = conn.execute(
        text(
            "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = :tbl"
        ),
        {"tbl": table_name},
    ).fetchall()
    return {str(r[0]).lower(): str(r[1]).lower() for r in rows}


def _infer_stage_from_filename(filename: str) -> str:
    low = filename.lower()
    tokens = set(low.replace("-", "_").replace(".", "_").replace(" ", "_").split("_"))
    if "sentiment" in low or "inference" in low or "ai" in tokens:
        return "sentiment_analysis"
    if "clean" in low or "silver" in low or "preprocess" in low:
        return "cleaning"
    if "ingest" in low or "bronze" in low or "raw" in tokens:
        return "ingestion"
    if "warehouse" in low or "sql" in low or "load" in tokens:
        return "warehouse_load"
    return "pipeline_unknown"


def _categorize_error(code: str, filename: str) -> str:
    low = f"{filename} {code}".lower()
    if any(k in low for k in ("ai_inference", "inference", "model", "sentiment", "torch")):
        return "AI Inference"
    if any(k in low for k in ("encoding", "utf", "decode", "corrupt", "mojibake")):
        return "Encoding / Parsing"
    if any(k in low for k in ("missing", "empty", "null", "blank", "schema", "column", "invalid_key")):
        return "Schema / Missing Fields"
    if any(k in low for k in ("duplicate", "dup")):
        return "Deduplication"
    if any(k in low for k in ("short", "length", "too_short")):
        return "Text Quality"
    if any(k in low for k in ("date", "timestamp")):
        return "Date Validation"
    return "Other Data Quality"


def record_stage_telemetry(
    run_id: str,
    stage_order: int,
    stage_name: str,
    started_at: datetime,
    ended_at: datetime,
    records_in: int,
    records_out: int,
    status: str = "SUCCESS",
    log_dir: str = "logs",
) -> None:
    s_utc = _to_utc(started_at)
    e_utc = _to_utc(ended_at)
    duration = max(0.0, round((e_utc - s_utc).total_seconds(), 3))
    rec_in = max(0, int(records_in))
    rec_out = max(0, int(records_out))
    rec_dropped = max(0, rec_in - rec_out)

    entry = {
        "run_id": _safe_str(run_id, 120, "RUN_UNKNOWN"),
        "stage_order": int(stage_order),
        "stage_name": _safe_str(stage_name, 180, "unknown"),
        "started_at": s_utc.isoformat(),
        "ended_at": e_utc.isoformat(),
        "duration_seconds": duration,
        "records_in": rec_in,
        "records_out": rec_out,
        "records_dropped": rec_dropped,
        "status": _safe_str(status, 60, "UNKNOWN").upper(),
        "run_day_of_week": int(s_utc.isoweekday()),  # 1=Mon .. 7=Sun
        "run_hour": int(s_utc.hour),
    }

    target_dir = Path(log_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    tel_path = target_dir / TELEMETRY_FILENAME
    with open(tel_path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")


def collect_stage_telemetry(log_dir: str = "logs") -> pd.DataFrame:
    logger = setup_logger("monitor", log_dir)
    tel_path = Path(log_dir) / TELEMETRY_FILENAME
    if not tel_path.exists() or tel_path.stat().st_size == 0:
        logger.info("No telemetry file found at %s", tel_path)
        return pd.DataFrame(columns=RUN_COLS)

    records: List[Dict[str, Any]] = []
    bad_lines = 0
    with open(tel_path, "r", encoding="utf-8-sig") as fh:
        for line in fh:
            raw = line.strip()
            if not raw:
                continue
            try:
                obj = json.loads(raw)
                if isinstance(obj, dict):
                    records.append(obj)
            except json.JSONDecodeError:
                bad_lines += 1

    if bad_lines:
        logger.warning("Skipped %d malformed line(s) in %s", bad_lines, tel_path)
    if not records:
        return pd.DataFrame(columns=RUN_COLS)

    df = pd.DataFrame(records)
    for col in RUN_COLS:
        if col not in df.columns:
            df[col] = 0 if col in {"stage_order", "duration_seconds", "records_in", "records_out", "records_dropped", "run_day_of_week", "run_hour"} else ""

    df["stage_order"] = pd.to_numeric(df["stage_order"], errors="coerce").fillna(0).astype("int64")
    df["duration_seconds"] = pd.to_numeric(df["duration_seconds"], errors="coerce").fillna(0.0).round(3)
    for int_col in ("records_in", "records_out", "records_dropped", "run_day_of_week", "run_hour"):
        df[int_col] = pd.to_numeric(df[int_col], errors="coerce").fillna(0).astype("int64")

    df = df.drop_duplicates(subset=["run_id", "stage_order", "stage_name"], keep="last")
    df = df.sort_values(by=["started_at", "stage_order"], kind="mergesort").reset_index(drop=True)
    return df[RUN_COLS]


def analyze_data_quality_errors(
    failed_dir: str = "data/failed",
    snapshot_date: Optional[str] = None,
    log_dir: str = "logs",
) -> pd.DataFrame:
    logger = setup_logger("monitor", log_dir)
    fdir = Path(failed_dir)
    if not fdir.exists():
        logger.info("Failed directory not found: %s", fdir)
        return pd.DataFrame(columns=ERROR_COLS)

    now_utc = datetime.now(timezone.utc)
    snap_str = snapshot_date or now_utc.strftime("%Y-%m-%d")
    fallback_dow = int(now_utc.isoweekday())
    fallback_hour = int(now_utc.hour)

    agg_counts: Dict[tuple, int] = {}
    csv_files = sorted(p for p in fdir.glob("*.csv") if p.is_file() and p.stat().st_size > 0)

    for csv_path in csv_files:
        stage_name = _infer_stage_from_filename(csv_path.name)
        try:
            header_cols = list(pd.read_csv(csv_path, nrows=0, encoding="utf-8-sig").columns)
        except Exception as exc:
            logger.warning("Failed to read header of %s: %s", csv_path, exc)
            continue

        reason_col = next((c for c in ("reason", "failure_reason", "error_code", "error", "error_type") if c in header_cols), None)
        ts_col = next((c for c in ("_failed_at", "failed_at", "timestamp", "_cleaned_at", "_ingested_at") if c in header_cols), None)
        usecols = [c for c in (reason_col, ts_col) if c]

        try:
            reader = (
                pd.read_csv(csv_path, usecols=usecols, dtype=str, chunksize=50_000, encoding="utf-8-sig")
                if usecols
                else pd.read_csv(csv_path, usecols=[header_cols[0]], dtype=str, chunksize=50_000, encoding="utf-8-sig")
            )
            for chunk in reader:
                if reason_col and reason_col in chunk.columns:
                    codes = chunk[reason_col].fillna("unspecified").astype(str).str.strip()
                    codes = codes.replace("", "unspecified")
                else:
                    codes = pd.Series(["unspecified"] * len(chunk), index=chunk.index)

                if ts_col and ts_col in chunk.columns:
                    parsed_ts = pd.to_datetime(chunk[ts_col], format="mixed", utc=True, errors="coerce")
                    dows = (parsed_ts.dt.dayofweek + 1).fillna(fallback_dow).astype(int)
                    hours = parsed_ts.dt.hour.fillna(fallback_hour).astype(int)
                else:
                    dows = pd.Series([fallback_dow] * len(chunk), index=chunk.index)
                    hours = pd.Series([fallback_hour] * len(chunk), index=chunk.index)

                tmp = pd.DataFrame({"code": codes, "dow": dows, "hour": hours})
                for (code, dow, hour), cnt in tmp.groupby(["code", "dow", "hour"]).size().items():
                    clean_code = _safe_str(code, 380, "unspecified")
                    cat = _categorize_error(clean_code, csv_path.name)
                    key = (snap_str, stage_name, cat, clean_code, int(dow), int(hour))
                    agg_counts[key] = agg_counts.get(key, 0) + int(cnt)
        except Exception as exc:
            logger.warning("Failed scanning %s: %s", csv_path, exc)

    if not agg_counts:
        return pd.DataFrame(columns=ERROR_COLS)

    rows = [
        {
            "snapshot_date": k[0],
            "stage_name": k[1],
            "error_category": k[2],
            "raw_failure_code": k[3],
            "error_count": v,
            "day_of_week": k[4],
            "hour_of_day": k[5],
        }
        for k, v in agg_counts.items()
    ]
    df = pd.DataFrame(rows).sort_values(by=["snapshot_date", "stage_name", "error_count"], ascending=[True, True, False])
    return df[ERROR_COLS].reset_index(drop=True)


def _iter_layer_files(layer_dir: Path, preferred_name: str) -> List[Path]:
    pref = layer_dir / preferred_name
    if pref.exists() and pref.stat().st_size > 0:
        return [pref]
    if not layer_dir.exists():
        return []
    return sorted(p for p in layer_dir.glob("*.csv") if p.is_file() and p.stat().st_size > 0)


def build_hourly_throughput(config_path: str = "config/config.yaml") -> pd.DataFrame:
    cfg = load_config(config_path)
    paths = cfg.get("paths", {})
    logger = setup_logger("monitor", paths.get("logs_dir", "logs"))

    layer_specs = [
        ("bronze", Path(paths.get("bronze_dir", "data/bronze")), "bronze_reviews.csv", ("_ingested_at", "ingested_at")),
        ("silver", Path(paths.get("silver_dir", "data/silver")), "silver_reviews.csv", ("_cleaned_at", "cleaned_at")),
        ("gold", Path(paths.get("gold_dir", "data/gold")), "gold_reviews.csv", ("_enriched_at", "enriched_at", "_cleaned_at")),
    ]

    buckets: Dict[tuple, int] = {}
    for layer_name, layer_dir, pref_name, ts_candidates in layer_specs:
        files = _iter_layer_files(layer_dir, pref_name)
        for csv_path in files:
            try:
                cols = list(pd.read_csv(csv_path, nrows=0, encoding="utf-8-sig").columns)
            except Exception as exc:
                logger.warning("Skipping %s during throughput scan: %s", csv_path, exc)
                continue
            ts_col = next((c for c in ts_candidates if c in cols), None)
            if not ts_col:
                continue
            try:
                for chunk in pd.read_csv(csv_path, usecols=[ts_col], dtype=str, chunksize=100_000, encoding="utf-8-sig"):
                    parsed = pd.to_datetime(chunk[ts_col], format="mixed", utc=True, errors="coerce").dropna()
                    if parsed.empty:
                        continue
                    act_date = parsed.dt.strftime("%Y-%m-%d")
                    dow = (parsed.dt.dayofweek + 1).astype(int)
                    hr = parsed.dt.hour.astype(int)
                    grouped = pd.DataFrame({"d": act_date, "w": dow, "h": hr}).groupby(["d", "w", "h"]).size()
                    for (d_val, w_val, h_val), cnt in grouped.items():
                        key = (str(d_val), int(w_val), int(h_val), layer_name)
                        buckets[key] = buckets.get(key, 0) + int(cnt)
            except Exception as exc:
                logger.warning("Failed reading throughput column '%s' from %s: %s", ts_col, csv_path, exc)

    if not buckets:
        return pd.DataFrame(columns=THROUGHPUT_COLS)

    rows = [
        {
            "activity_date": k[0],
            "day_of_week": k[1],
            "hour_of_day": k[2],
            "layer_name": k[3],
            "records_processed": v,
        }
        for k, v in buckets.items()
    ]
    df = pd.DataFrame(rows).sort_values(by=["activity_date", "hour_of_day", "layer_name"]).reset_index(drop=True)
    return df[THROUGHPUT_COLS]


def _batched_exec(conn: Any, sql_stmt: str, rows: List[Dict[str, Any]], batch_size: int) -> None:
    if not rows:
        return
    stmt = text(sql_stmt)
    for start in range(0, len(rows), max(1, batch_size)):
        conn.execute(stmt, rows[start : start + batch_size])


def upload_monitoring_to_azure_sql(
    runs_df: Optional[pd.DataFrame] = None,
    errors_df: Optional[pd.DataFrame] = None,
    throughput_df: Optional[pd.DataFrame] = None,
    engine: Optional[Engine] = None,
    config_path: str = "config/config.yaml",
    db_config_path: str = "config/database.yaml",
    ensure_schema: bool = False,
    batch_size: int = 1000,
) -> Dict[str, int]:
    cfg = load_config(config_path)
    paths = cfg.get("paths", {})
    log_dir = paths.get("logs_dir", "logs")
    failed_dir = paths.get("failed_dir", "data/failed")
    logger = setup_logger("monitor", log_dir)

    if runs_df is None:
        runs_df = collect_stage_telemetry(log_dir=log_dir)
    if errors_df is None:
        errors_df = analyze_data_quality_errors(failed_dir=failed_dir, log_dir=log_dir)
    if throughput_df is None:
        throughput_df = build_hourly_throughput(config_path=config_path)

    counts = {"runs": 0, "errors": 0, "throughput": 0}
    if runs_df.empty and errors_df.empty and throughput_df.empty:
        logger.info("Monitoring upload skipped: all 3 telemetry DataFrames are empty.")
        return counts

    owns_engine = engine is None
    if engine is None:
        engine = get_sql_engine(db_config_path=db_config_path)

    try:
        wait_for_azure_db(engine, logger=logger)
        if ensure_schema:
            schema_path = Path("sql/monitoring_schema.sql")
            if schema_path.exists():
                execute_sql_script(engine, schema_path, logger=logger)

        with engine.begin() as conn:
            # 1. Fact_Pipeline_Runs (idempotent delete-by-key + insert)
            if not runs_df.empty:
                run_types = _get_table_column_types(conn, "Fact_Pipeline_Runs")
                if run_types:
                    dow_numeric = run_types.get("run_day_of_week", "tinyint") in _NUMERIC_SQL_TYPES
                    run_rows = []
                    for rec in runs_df.to_dict(orient="records"):
                        s_ts = pd.to_datetime(rec.get("started_at"), format="mixed", utc=True, errors="coerce")
                        e_ts = pd.to_datetime(rec.get("ended_at"), format="mixed", utc=True, errors="coerce")
                        if pd.isna(s_ts) or pd.isna(e_ts):
                            continue
                        run_rows.append(
                            {
                                "run_id": _safe_str(rec.get("run_id"), 120, "RUN_UNKNOWN"),
                                "stage_order": int(rec.get("stage_order", 0)),
                                "stage_name": _safe_str(rec.get("stage_name"), 180, "unknown"),
                                "started_at": s_ts.tz_convert(None).to_pydatetime(),
                                "ended_at": e_ts.tz_convert(None).to_pydatetime(),
                                "duration_seconds": round(max(0.0, float(rec.get("duration_seconds", 0.0))), 3),
                                "records_in": max(0, int(rec.get("records_in", 0))),
                                "records_out": max(0, int(rec.get("records_out", 0))),
                                "records_dropped": max(0, int(rec.get("records_dropped", 0))),
                                "status": _safe_str(rec.get("status"), 60, "UNKNOWN").upper(),
                                "run_day_of_week": _format_dow_for_sql(rec.get("run_day_of_week"), dow_numeric),
                                "run_hour": max(0, min(23, int(rec.get("run_hour", 0)))),
                            }
                        )
                    if run_rows:
                        conn.execute(text("""
                            IF OBJECT_ID(N'tempdb..#stg_runs', N'U') IS NOT NULL DROP TABLE #stg_runs;
                            CREATE TABLE #stg_runs (
                                run_id NVARCHAR(64) NOT NULL,
                                stage_order INT NOT NULL,
                                stage_name NVARCHAR(100) NOT NULL
                            );
                        """))
                        _batched_exec(
                            conn,
                            "INSERT INTO #stg_runs (run_id, stage_order, stage_name) VALUES (:run_id, :stage_order, :stage_name)",
                            [{"run_id": r["run_id"], "stage_order": r["stage_order"], "stage_name": r["stage_name"]} for r in run_rows],
                            batch_size,
                        )
                        conn.execute(text("""
                            DELETE t
                            FROM dbo.Fact_Pipeline_Runs AS t
                            INNER JOIN #stg_runs AS s
                                ON t.run_id = s.run_id
                               AND t.stage_order = s.stage_order
                               AND t.stage_name = s.stage_name;
                        """))
                        _batched_exec(
                            conn,
                            "INSERT INTO dbo.Fact_Pipeline_Runs "
                            "(run_id, stage_order, stage_name, started_at, ended_at, duration_seconds, records_in, records_out, records_dropped, status, run_day_of_week, run_hour) "
                            "VALUES (:run_id, :stage_order, :stage_name, :started_at, :ended_at, :duration_seconds, :records_in, :records_out, :records_dropped, :status, :run_day_of_week, :run_hour)",
                            run_rows,
                            batch_size,
                        )
                        counts["runs"] = len(run_rows)

            # 2. Fact_Pipeline_Errors (replace by snapshot_date)
            if not errors_df.empty:
                err_types = _get_table_column_types(conn, "Fact_Pipeline_Errors")
                if err_types:
                    dow_numeric = err_types.get("day_of_week", "tinyint") in _NUMERIC_SQL_TYPES
                    err_rows = []
                    snap_dates: set[str] = set()
                    for rec in errors_df.to_dict(orient="records"):
                        sd = str(rec.get("snapshot_date", "")).strip()[:10]
                        if not sd:
                            continue
                        snap_dates.add(sd)
                        err_rows.append(
                            {
                                "snapshot_date": sd,
                                "stage_name": _safe_str(rec.get("stage_name"), 180, "pipeline_unknown"),
                                "error_category": _safe_str(rec.get("error_category"), 180, "Other Data Quality"),
                                "raw_failure_code": _safe_str(rec.get("raw_failure_code"), 380, "unspecified"),
                                "error_count": max(0, int(rec.get("error_count", 0))),
                                "day_of_week": _format_dow_for_sql(rec.get("day_of_week"), dow_numeric),
                                "hour_of_day": max(0, min(23, int(rec.get("hour_of_day", 0)))),
                            }
                        )
                    if err_rows:
                        for sd in sorted(snap_dates):
                            conn.execute(text("DELETE FROM dbo.Fact_Pipeline_Errors WHERE snapshot_date = :sd"), {"sd": sd})
                        _batched_exec(
                            conn,
                            "INSERT INTO dbo.Fact_Pipeline_Errors "
                            "(snapshot_date, stage_name, error_category, raw_failure_code, error_count, day_of_week, hour_of_day) "
                            "VALUES (:snapshot_date, :stage_name, :error_category, :raw_failure_code, :error_count, :day_of_week, :hour_of_day)",
                            err_rows,
                            batch_size,
                        )
                        counts["errors"] = len(err_rows)

            # 3. Fact_Pipeline_Throughput_Hourly (replace by activity_date)
            if not throughput_df.empty:
                tp_types = _get_table_column_types(conn, "Fact_Pipeline_Throughput_Hourly")
                if tp_types:
                    dow_numeric = tp_types.get("day_of_week", "tinyint") in _NUMERIC_SQL_TYPES
                    tp_rows = []
                    act_dates: set[str] = set()
                    for rec in throughput_df.to_dict(orient="records"):
                        ad = str(rec.get("activity_date", "")).strip()[:10]
                        if not ad:
                            continue
                        act_dates.add(ad)
                        tp_rows.append(
                            {
                                "activity_date": ad,
                                "day_of_week": _format_dow_for_sql(rec.get("day_of_week"), dow_numeric),
                                "hour_of_day": max(0, min(23, int(rec.get("hour_of_day", 0)))),
                                "layer_name": _safe_str(rec.get("layer_name"), 90, "unknown"),
                                "records_processed": max(0, int(rec.get("records_processed", 0))),
                            }
                        )
                    if tp_rows:
                        for ad in sorted(act_dates):
                            conn.execute(text("DELETE FROM dbo.Fact_Pipeline_Throughput_Hourly WHERE activity_date = :ad"), {"ad": ad})
                        _batched_exec(
                            conn,
                            "INSERT INTO dbo.Fact_Pipeline_Throughput_Hourly "
                            "(activity_date, day_of_week, hour_of_day, layer_name, records_processed) "
                            "VALUES (:activity_date, :day_of_week, :hour_of_day, :layer_name, :records_processed)",
                            tp_rows,
                            batch_size,
                        )
                        counts["throughput"] = len(tp_rows)

        logger.info("Monitoring upload completed -> %s", counts)
        return counts
    finally:
        if owns_engine:
            engine.dispose()


if __name__ == "__main__":
    print(upload_monitoring_to_azure_sql())
