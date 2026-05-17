# NYC Taxi ETL Pipeline — Prefect + Docker + PostgreSQL

A production-style ETL pipeline built with **Prefect 3**, **Docker Compose**, and **PostgreSQL**,
using the public NYC Yellow Taxi dataset.

Mirrors the exact stack used at Finrep:
`@flow` / `@task` decorators · retries · work pools · deployments · docker-compose · sync_status tracking

---

## Architecture

```
NYC Taxi API (Parquet)
        │
        ▼
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Flow 1: Ingest │ ──▶ │ Flow 2: Transform│ ──▶ │ Flow 3: Report  │
│  Download data  │     │ Feature Engineer │     │ KPI Dashboard   │
│  Load Postgres  │     │ Daily Summary    │     │ Pipeline Health  │
└─────────────────┘     └─────────────────┘     └─────────────────┘
        │                       │                       │
        └───────────────────────▼───────────────────────┘
                        PostgreSQL
                   ┌─────────────────┐
                   │  taxi_trips      │  ← raw data
                   │  daily_summary   │  ← aggregated
                   │  sync_status     │  ← CDC pattern
                   └─────────────────┘
```

---

## Project Structure

```
nyc-taxi-etl/
├── flows/
│   ├── ingest_flow.py      ← Flow 1: Download + Load to Postgres
│   ├── transform_flow.py   ← Flow 2: Feature Engineering + Daily Summary
│   └── report_flow.py      ← Flow 3: KPI Report
├── utils/
│   └── db.py               ← SQLAlchemy engine + connection pooling
├── .github/
│   └── workflows/
│       └── deploy.yml      ← GitHub Actions CI/CD
├── main.py                 ← Full pipeline orchestrator
├── prefect.yaml            ← Deployment config (prefect deploy --all)
├── docker-compose.yml      ← Prefect server + worker + Postgres
├── Dockerfile
├── requirements.txt
├── init_db.sql             ← DB schema
└── .env                    ← Environment variables
```

---

## Quickstart (30 minutes)

### Step 1 — Clone and open in VS Code
```bash
cd nyc-taxi-etl
code .
```

### Step 2 — Start all services
```bash
docker compose up -d
```
This starts:
- **Prefect Server** at http://localhost:4200
- **Prefect Worker** (watches for flow runs)
- **PostgreSQL** at localhost:5432

### Step 3 — Install dependencies locally
```bash
pip install -r requirements.txt
```

### Step 4 — Run the full pipeline
```bash
python main.py
```

### Step 5 — Or run each flow individually
```bash
# Ingest only
python flows/ingest_flow.py

# Transform only
python flows/transform_flow.py

# Report only
python flows/report_flow.py
```

### Step 6 — Deploy to Prefect (with scheduling)
```bash
prefect work-pool create local-pool --type process
prefect deploy --all
```

---

## Prefect UI

Open http://localhost:4200 to see:
- All flow runs and their status
- Task-level logs and retries
- Scheduled deployments
- Work pool health

---

## What this demonstrates (for interview)

| Concept | Where |
|---|---|
| `@flow` and `@task` decorators | all flows |
| `retries` and `retry_delay_seconds` | ingest_flow.py, transform_flow.py |
| `on_failure` hook | ingest_flow.py |
| `flow_run_name` dynamic naming | all flows |
| Work pools + deployments | prefect.yaml |
| `prefect deploy --all` | prefect.yaml |
| Docker + docker-compose | Dockerfile, docker-compose.yml |
| Multi-container stack | docker-compose.yml |
| Connection pooling (SQLAlchemy) | utils/db.py |
| Bulk inserts (pandas to_sql) | ingest_flow.py, transform_flow.py |
| CDC sync_status pattern | all flows |
| GitHub Actions CI/CD | .github/workflows/deploy.yml |

---

## Connect to Postgres directly
```bash
docker exec -it etl-postgres psql -U etl -d nyc_taxi
```
```sql
SELECT * FROM daily_summary LIMIT 10;
SELECT * FROM sync_status;
```
