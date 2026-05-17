"""
Flow 2: Transform & Feature Engineering
─────────────────────────────────────────
Reads raw taxi_trips from Postgres, engineers features,
and writes a daily_summary reporting table.
Mirrors Finrep's transformation flows.
"""

from datetime import datetime
from sqlalchemy import text
import pandas as pd
from prefect import flow, task, get_run_logger


# ── Tasks ──────────────────────────────────────────────────────────────────

@task(name="read-from-postgres", retries=2, retry_delay_seconds=5)
def read_trips() -> pd.DataFrame:
    """Read taxi trips from Postgres."""
    from utils.db import get_engine
    logger = get_run_logger()

    engine = get_engine()
    df = pd.read_sql("SELECT * FROM taxi_trips", engine)
    logger.info(f"Read {len(df):,} rows from taxi_trips")
    return df


@task(name="feature-engineering")
def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Feature engineering:
    - Extract trip date, hour, day of week
    - Calculate trip duration in minutes
    - Flag long trips and high-tip trips
    - Calculate tip percentage
    """
    logger = get_run_logger()

    df["pickup_datetime"] = pd.to_datetime(df["pickup_datetime"])
    df["dropoff_datetime"] = pd.to_datetime(df["dropoff_datetime"])

    # Time features
    df["trip_date"]    = df["pickup_datetime"].dt.date
    df["pickup_hour"]  = df["pickup_datetime"].dt.hour
    df["day_of_week"]  = df["pickup_datetime"].dt.day_name()

    # Duration
    df["duration_mins"] = (
        (df["dropoff_datetime"] - df["pickup_datetime"])
        .dt.total_seconds() / 60
    ).round(2)

    # Filter unrealistic durations
    df = df[(df["duration_mins"] > 1) & (df["duration_mins"] < 180)]

    # Derived features
    df["tip_pct"]      = (df["tip_amount"] / df["fare_amount"] * 100).round(2)
    df["is_long_trip"] = df["trip_distance"] > 10
    df["is_high_tip"]  = df["tip_pct"] > 20
    df["cost_per_mile"]= (df["fare_amount"] / df["trip_distance"]).round(2)

    logger.info(f"Feature engineering done — {len(df):,} rows, {len(df.columns)} columns")
    return df


@task(name="build-daily-summary")
def build_daily_summary(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate trips by date into a daily_summary table."""
    logger = get_run_logger()

    summary = df.groupby("trip_date").agg(
        total_trips   =("id",            "count"),
        avg_fare      =("fare_amount",   "mean"),
        avg_distance  =("trip_distance", "mean"),
        avg_tip       =("tip_amount",    "mean"),
        total_revenue =("total_amount",  "sum"),
    ).reset_index()

    summary["avg_fare"]     = summary["avg_fare"].round(2)
    summary["avg_distance"] = summary["avg_distance"].round(2)
    summary["avg_tip"]      = summary["avg_tip"].round(2)
    summary["total_revenue"]= summary["total_revenue"].round(2)

    logger.info(f"Built daily summary — {len(summary)} days")
    return summary


@task(name="write-daily-summary", retries=2, retry_delay_seconds=5)
def write_summary(summary: pd.DataFrame) -> int:
    """Write daily summary to Postgres."""
    from utils.db import get_engine
    logger = get_run_logger()

    engine = get_engine()

    with engine.connect() as conn:
        conn.execute(text("TRUNCATE TABLE daily_summary RESTART IDENTITY"))
        conn.commit()

    summary.to_sql(
        "daily_summary",
        engine,
        if_exists="append",
        index=False,
        method="multi",
        chunksize=1000
    )

    logger.info(f"Written {len(summary)} rows to daily_summary")
    return len(summary)


@task(name="record-sync-status-transform")
def record_sync_status(rows: int, started_at: datetime):
    from utils.db import get_engine
    engine = get_engine()
    with engine.connect() as conn:
        conn.execute(text("""
            INSERT INTO sync_status (flow_name, status, rows_processed, started_at, finished_at)
            VALUES (:fn, :st, :rows, :started, :finished)
        """), {"fn": "transform-nyc-taxi", "st": "SUCCESS",
               "rows": rows, "started": started_at, "finished": datetime.now()})
        conn.commit()


# ── Flow ───────────────────────────────────────────────────────────────────

@flow(name="transform-nyc-taxi", flow_run_name="transform-{date}")
def transform_flow(date: str = "today"):
    """
    Transformation flow.
    Steps: Read Postgres → Feature Engineering → Daily Summary → Write back
    """
    logger = get_run_logger()
    started_at = datetime.now()
    logger.info("🔧 Starting transformation flow")

    # Step 1: Read raw data
    df = read_trips()

    # Step 2: Feature engineering
    df_features = engineer_features(df)

    # Step 3: Build daily summary
    summary = build_daily_summary(df_features)

    # Step 4: Write summary
    rows = write_summary(summary)

    # Step 5: Record status
    record_sync_status(rows, started_at)

    logger.info(f"✅ Transform complete — {rows} summary rows written")
    return rows


if __name__ == "__main__":
    transform_flow()
