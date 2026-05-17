"""
Flow 3: Reporting
──────────────────
Reads daily_summary from Postgres and prints a KPI report to console.
In prod this would send to Slack / email / dashboard.
Mirrors Finrep's scheduled alert flows.
"""

from datetime import datetime
import pandas as pd
from sqlalchemy import text
from prefect import flow, task, get_run_logger


# ── Tasks ──────────────────────────────────────────────────────────────────

@task(name="read-summary")
def read_summary() -> pd.DataFrame:
    from utils.db import get_engine
    logger = get_run_logger()
    engine = get_engine()
    df = pd.read_sql("SELECT * FROM daily_summary ORDER BY trip_date", engine)
    logger.info(f"Read {len(df)} days of summary data")
    return df


@task(name="read-sync-log")
def read_sync_log() -> pd.DataFrame:
    from utils.db import get_engine
    engine = get_engine()
    return pd.read_sql("SELECT * FROM sync_status ORDER BY started_at DESC LIMIT 10", engine)


@task(name="generate-kpi-report")
def generate_report(summary: pd.DataFrame, sync_log: pd.DataFrame):
    """Print KPI report — in prod this would post to Slack / email."""
    logger = get_run_logger()

    if summary.empty:
        logger.warning("No summary data found — run ingest + transform first")
        return

    print("\n" + "="*60)
    print("       NYC TAXI ETL — KPI REPORT")
    print("="*60)

    # Overall stats
    print(f"\n📊 OVERALL STATS")
    print(f"   Total trips       : {summary['total_trips'].sum():,}")
    print(f"   Total revenue     : ${summary['total_revenue'].sum():,.2f}")
    print(f"   Avg fare          : ${summary['avg_fare'].mean():.2f}")
    print(f"   Avg distance      : {summary['avg_distance'].mean():.2f} miles")
    print(f"   Avg tip           : ${summary['avg_tip'].mean():.2f}")
    print(f"   Days of data      : {len(summary)}")

    # Top 5 busiest days
    print(f"\n🏆 TOP 5 BUSIEST DAYS")
    top5 = summary.nlargest(5, "total_trips")[["trip_date", "total_trips", "total_revenue"]]
    for _, row in top5.iterrows():
        print(f"   {row['trip_date']}  →  {row['total_trips']:,} trips  |  ${row['total_revenue']:,.0f}")

    # Top 5 highest revenue days
    print(f"\n💰 TOP 5 REVENUE DAYS")
    rev5 = summary.nlargest(5, "total_revenue")[["trip_date", "total_revenue", "avg_fare"]]
    for _, row in rev5.iterrows():
        print(f"   {row['trip_date']}  →  ${row['total_revenue']:,.0f}  |  avg fare ${row['avg_fare']:.2f}")

    # Pipeline health
    print(f"\n⚙️  PIPELINE RUNS (last 10)")
    for _, row in sync_log.iterrows():
        status_icon = "✅" if row["status"] == "SUCCESS" else "❌"
        print(f"   {status_icon} {row['flow_name']}  |  {row['rows_processed']:,} rows  |  {row['finished_at']}")

    print("\n" + "="*60 + "\n")
    logger.info("✅ Report generated")


# ── Flow ───────────────────────────────────────────────────────────────────

@flow(name="report-nyc-taxi", flow_run_name="report-{date}")
def report_flow(date: str = "today"):
    """
    Reporting flow.
    Steps: Read summary → Read sync log → Generate KPI report
    """
    logger = get_run_logger()
    logger.info("📋 Starting report flow")

    summary  = read_summary()
    sync_log = read_sync_log()
    generate_report(summary, sync_log)

    logger.info("✅ Report flow complete")


if __name__ == "__main__":
    report_flow()
