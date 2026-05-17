"""
Main Pipeline — runs all 3 flows in sequence.
Run this to execute the full ETL: Ingest → Transform → Report
"""

from flows.ingest_flow import ingest_flow
from flows.transform_flow import transform_flow
from flows.report_flow import report_flow
from prefect import flow, get_run_logger


@flow(name="nyc-taxi-full-pipeline", flow_run_name="full-pipeline")
def full_pipeline():
    """
    Full ETL Pipeline:
    1. Ingest   — Download NYC Taxi data → Load to Postgres
    2. Transform — Feature Engineering → Daily Summary
    3. Report   — KPI Report from summary table
    """
    logger = get_run_logger()
    logger.info("🚀 Starting full NYC Taxi ETL pipeline")

    # Flow 1: Ingest
    rows_ingested = ingest_flow()
    logger.info(f"Step 1 done — {rows_ingested:,} rows ingested")

    # Flow 2: Transform
    rows_transformed = transform_flow()
    logger.info(f"Step 2 done — {rows_transformed} summary rows")

    # Flow 3: Report
    report_flow()
    logger.info("Step 3 done — report generated")

    logger.info("✅ Full pipeline complete!")


if __name__ == "__main__":
    full_pipeline()
