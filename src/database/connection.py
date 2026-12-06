import os
import re
import time
import urllib.parse
import pandas as pd
import yaml
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from src.utils.logger import get_logger

logger = get_logger("database_loader")

TRANSIENT_SQL_CODES = ("40613", "40197", "40501", "10928", "10929", "08S01", "08001", "hyt00", "not currently available", "login timeout expired", "timeout error", "delay in login response")


def truncate_utf16(val, max_bytes: int = 500):
    if val is None or pd.isna(val) or isinstance(val, float):
        return None
    txt = str(val).strip()
    if not txt:
        return None
    return txt.encode("utf-16-le")[:max_bytes].decode("utf-16-le", errors="ignore")


def load_config(config_path: str = "config/config.yaml") -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def get_sql_engine() -> Engine:
    load_dotenv()
    server = os.getenv("DB_SERVER", "localhost")
    port = os.getenv("DB_PORT", "1433")
    database = os.getenv("DB_NAME", "CustomerFeedbackDW")
    username = os.getenv("DB_USER", "sa")
    password = os.getenv("DB_PASSWORD", "")
    driver = os.getenv("DB_DRIVER", "ODBC Driver 18 for SQL Server")

    server_str = server if "database.windows.net" in server else f"{server},{port}"
    odbc_str = (
        f"DRIVER={{{driver}}};"
        f"SERVER={server_str};"
        f"DATABASE={database};"
        f"UID={username};"
        f"PWD={password};"
        "Encrypt=yes;"
        "TrustServerCertificate=yes;"
        "Connection Timeout=60;"
    )
    return create_engine(
        f"mssql+pyodbc:///?odbc_connect={urllib.parse.quote_plus(odbc_str)}",
        fast_executemany=True,
        pool_pre_ping=True,
    )


def wait_for_azure_db(engine: Engine) -> None:
    max_retries = int(os.getenv("DB_MAX_RETRIES", "5"))
    retry_delay = int(os.getenv("DB_RETRY_DELAY", "20"))

    for attempt in range(1, max_retries + 1):
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info("Connected to SQL Server / Azure SQL Database successfully.")
            return
        except Exception as exc:
            err_msg = str(exc).lower()
            is_transient = any(code in err_msg for code in TRANSIENT_SQL_CODES)
            if is_transient and attempt < max_retries:
                logger.warning(
                    f"Database is waking up from Serverless Auto-Pause (attempt {attempt}/{max_retries}). "
                    f"Retrying in {retry_delay}s..."
                )
                time.sleep(retry_delay)
            else:
                raise


def execute_sql_script(engine: Engine, script_path: str) -> None:
    if not os.path.exists(script_path):
        raise FileNotFoundError(f"SQL script not found: {script_path}")

    sql_script = open(script_path, "r", encoding="utf-8-sig").read()
    batches = [
        b.strip()
        for b in re.split(r"^\s*GO\s*$", sql_script, flags=re.MULTILINE | re.IGNORECASE)
        if b.strip()
    ]
    with engine.begin() as conn:
        for batch in batches:
            conn.execute(text(batch))


def load_warehouse_to_sql(config_path: str = "config/config.yaml") -> None:
    config = load_config(config_path)
    warehouse_dir = os.path.join(config["paths"]["gold_dir"], "warehouse_tables")
    db_cfg = config.get("database", {})
    schema_path = db_cfg.get("schema_path", "sql/warehouse_schema.sql")
    views_path = db_cfg.get("views_path", "sql/aggregations.sql")
    chunk_size = int(db_cfg.get("chunk_size", 2500))

    engine = get_sql_engine()
    wait_for_azure_db(engine)
    execute_sql_script(engine, schema_path)
    logger.info("Verified Star Schema v3.1 tables & indexes in Azure SQL.")

    dim_prod_df = pd.read_csv(os.path.join(warehouse_dir, "dim_product.csv"), dtype=str)
    existing_prods = pd.read_sql("SELECT product_id FROM Dim_Product", engine)
    new_prods = dim_prod_df[~dim_prod_df["product_id"].isin(existing_prods["product_id"])][
        ["product_id", "product_name", "category"]
    ].copy()
    if not new_prods.empty:
        new_prods["product_id"] = new_prods["product_id"].str.slice(0, 100)
        new_prods["product_name"] = new_prods["product_name"].apply(lambda x: truncate_utf16(x, 500))
        new_prods["category"] = new_prods["category"].str.slice(0, 100)
        new_prods.to_sql("Dim_Product", engine, if_exists="append", index=False, chunksize=chunk_size)
    logger.info(f"Dim_Product: inserted {len(new_prods):,} new rows.")

    db_prod_map = pd.read_sql("SELECT product_id, product_key FROM Dim_Product", engine)

    dim_date_df = pd.read_csv(os.path.join(warehouse_dir, "dim_date.csv"))
    existing_dates = pd.read_sql("SELECT date_key FROM Dim_Date", engine)
    new_dates = dim_date_df[~dim_date_df["date_key"].isin(existing_dates["date_key"])].copy()
    if not new_dates.empty:
        new_dates.to_sql("Dim_Date", engine, if_exists="append", index=False, chunksize=1000)
    logger.info(f"Dim_Date: inserted {len(new_dates):,} new rows.")

    fact_df = pd.read_csv(os.path.join(warehouse_dir, "fact_customer_feedback.csv"), dtype=str)
    fact_df = fact_df.merge(
        dim_prod_df[["product_key", "product_id"]].rename(columns={"product_key": "local_pk"}),
        left_on="product_key",
        right_on="local_pk",
        how="left",
    )
    fact_df = fact_df.drop(columns=["product_key", "local_pk", "feedback_key"]).merge(
        db_prod_map, on="product_id", how="left"
    ).drop(columns=["product_id"])

    existing_reviews = pd.read_sql("SELECT review_id FROM Fact_Customer_Feedback", engine)
    new_facts = fact_df[~fact_df["review_id"].isin(existing_reviews["review_id"])].copy()

    if not new_facts.empty:
        new_facts["product_key"] = new_facts["product_key"].astype(int)
        new_facts["date_key"] = new_facts["date_key"].astype(int)
        new_facts["has_original_date"] = pd.to_numeric(new_facts["has_original_date"], errors="coerce").fillna(1).astype(int)
        new_facts["review_title"] = new_facts["review_title"].apply(lambda x: truncate_utf16(x, 290))
        new_facts["language"] = new_facts["language"].fillna("en").astype(str).str.slice(0, 10)
        new_facts["rating"] = pd.to_numeric(new_facts["rating"], errors="coerce").astype("Int64")
        new_facts["ai_rating"] = pd.to_numeric(new_facts["ai_rating"], errors="coerce").fillna(3).astype(int)
        new_facts["confidence"] = pd.to_numeric(new_facts["confidence"], errors="coerce").round(4)
        new_facts["_processed_at"] = pd.to_datetime(new_facts["_processed_at"], utc=True, errors="coerce").dt.tz_localize(None)
        new_facts["review_id"] = new_facts["review_id"].astype(str).str.slice(0, 100)
        new_facts["issue_type"] = new_facts["issue_type"].fillna("General Feedback").apply(lambda x: truncate_utf16(x, 290))
        new_facts["source"] = new_facts["source"].astype(str).str.slice(0, 50)

        fact_cols = [
            "review_id", "product_key", "date_key", "has_original_date", "review_title",
            "language", "rating", "ai_rating", "sentiment", "confidence", "issue_type", "source", "_processed_at"
        ]
        upload_df = new_facts[fact_cols].astype(object).where(pd.notna(new_facts[fact_cols]), None)
        upload_df.to_sql("Fact_Customer_Feedback", engine, if_exists="append", index=False, chunksize=chunk_size)

    logger.info(f"Fact_Customer_Feedback: inserted {len(new_facts):,} new rows.")

    if os.path.exists(views_path):
        execute_sql_script(engine, views_path)
        logger.info("Refreshed analytical views (vw_Summary_By_Product, vw_Summary_By_Date, vw_Summary_By_Issue).")


if __name__ == "__main__":
    load_warehouse_to_sql()
