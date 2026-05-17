"""
Flow 1: Ingest NYC Taxi data
─────────────────────────────
Downloads the NYC Yellow Taxi parquet file and loads it into Postgres.
Mirrors Finrep's ingestion flows with @flow/@task, retries, and sync_status tracking.
"""

import os
import requests
import pandas as pd
from io import BytesIO
from datetime import datetime
from sqlalchemy import text
from prefect import flow, task, get_run_logger
from dotenv import load_dotenv

load_dotenv()

NYC_TAXI_URL = os.getenv(
    "NYC_TAXI_URL",
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
)
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://etl:etl@localhost:5432/nyc_taxi")


# ── Tasks ──────────────────────────────────────────────────────────────────

@task(name="download-taxi-data", retries=3, retry_delay_seconds=10)
def download_data(url: str) -> pd.DataFrame:
    """Download NYC Taxi parquet file and return as DataFrame."""
    logger = get_run_logger()
    logger.info(f"Downloading data from {url}")

    response = requests.get(url, timeout=120)
    response.raise_for_status()

    df = pd.read_parquet(BytesIO(response.content))
    logger.info(f"Downloaded {len(df):,} rows")
    return df


@task(name="clean-taxi-data")
def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean and validate the raw taxi data.
    - Drop nulls in key columns
    - Remove negative fares/distances
    - Limit to first 50,000 rows so it runs fast locally
    """
    logger = get_run_logger()
    original_len = len(df)

    # Rename columns to match our DB schema
    df = df.rename(columns={
        "VendorID":              "vendor_id",
        "tpep_pickup_datetime":  "pickup_datetime",
        "tpep_dropoff_datetime": "dropoff_datetime",
        "passenger_count":       "passenger_count",
        "trip_distance":         "trip_distance",
        "PULocationID":          "pickup_location_id",
        "DOLocationID":          "dropoff_location_id",
        "payment_type":          "payment_type",
        "fare_amount":           "fare_amount",
        "tip_amount":            "tip_amount",
        "total_amount":          "total_amount",
    })

    # Keep only columns we need
    cols = [
        "vendor_id", "pickup_datetime", "dropoff_datetime",
        "passenger_count", "trip_distance", "pickup_location_id",
        "dropoff_location_id", "payment_type", "fare_amount",
        "tip_amount", "total_amount"
    ]
    df = df[[c for c in cols if c in df.columns]]

    # Drop rows with nulls in critical columns
    df = df.dropna(subset=["pickup_datetime", "fare_amount", "trip_distance"])

    # Remove bad data
    df = df[df["fare_amount"] > 0]
    df = df[df["trip_distance"] > 0]
    df = df[df["trip_distance"] < 200]   # filter unrealistic distances
    df = df[df["fare_amount"] < 500]     # filter outliers

    # Limit rows for local dev
    df = df.head(50_000)

    logger.info(f"Cleaned: {original_len:,} → {len(df):,} rows")
    return df


@task(name="load-to-postgres", retries=2, retry_delay_seconds=5)
def load_to_postgres(df: pd.DataFrame) -> int:
    """Bulk load cleaned data into taxi_trips table."""
    from utils.db import get_engine
    logger = get_run_logger()

    engine = get_engine()

    # Truncate old data first (for demo; in prod you'd upsert)
    with engine.connect() as conn:
        conn.execute(text("TRUNCATE TABLE taxi_trips RESTART IDENTITY"))
        conn.commit()

    # Bulk insert using pandas to_sql
    df.to_sql(
        "taxi_trips",
        engine,
        if_exists="append",
        index=False,
        method="multi",
        chunksize=5000
    )

    logger.info(f"Loaded {len(df):,} rows into taxi_trips")
    return len(df)


@task(name="record-sync-status")
def record_sync_status(flow_name: str, status: str, rows: int, started_at: datetime):
    """Track pipeline run status — mirrors Finrep's CDC sync_status pattern."""
    from utils.db import get_engine
    engine = get_engine()

    with engine.connect() as conn:
        conn.execute(text("""
            INSERT INTO sync_status (flow_name, status, rows_processed, started_at, finished_at)
            VALUES (:flow_name, :status, :rows, :started_at, :finished_at)
        """), {
            "flow_name": flow_name,
            "status": status,
            "rows": rows,
            "started_at": started_at,
            "finished_at": datetime.now()
        })
        conn.commit()


# ── Flow ───────────────────────────────────────────────────────────────────

def alert_on_failure(flow, run, state):
    """Failure hook — in prod this would send a Slack/email alert."""
    print(f"🚨 ALERT: Flow '{flow.name}' failed! State: {state}")


@flow(
    name="ingest-nyc-taxi",
    flow_run_name="ingest-{url}",
    on_failure=[alert_on_failure]
)
def ingest_flow(url: str = NYC_TAXI_URL):
    """
    Main ingestion flow.
    Steps: Download → Clean → Load to Postgres → Record status
    """
    logger = get_run_logger()
    started_at = datetime.now()
    logger.info("🚀 Starting NYC Taxi ingestion flow")

    # Step 1: Download
    raw_df = download_data(url)

    # Step 2: Clean
    clean_df = clean_data(raw_df)

    # Step 3: Load
    rows_loaded = load_to_postgres(clean_df)

    # Step 4: Record sync status (Finrep pattern)
    record_sync_status("ingest-nyc-taxi", "SUCCESS", rows_loaded, started_at)

    logger.info(f"✅ Ingestion complete — {rows_loaded:,} rows loaded")
    return rows_loaded


if __name__ == "__main__":
    ingest_flow()
