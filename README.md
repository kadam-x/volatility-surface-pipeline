# Equity Derivatives IV Surface Pipeline

Daily batch pipeline for computing implied volatility surfaces of equity options. Uses Black-Scholes inversion (Brent method), loads into a star-schema DuckDB data warehouse, and serves results via REST API and Grafana dashboard.

**Stack:** yfinance · FRED API · MinIO · DuckDB · Airflow · FastAPI · Grafana · Docker Compose

→ For detailed architecture, data model, and design decisions: [`docs/architecture.md`](docs/architecture.md)

---

## Table of Contents

- [Getting Started](#getting-started)
- [Services](#services)
- [API Endpoints](#api-endpoints)
- [Data Model](#data-model)
- [Project Structure](#project-structure)

---

## Getting Started

**Prerequisite:** Docker and Docker Compose v2 — no other dependencies required.

```bash
# 1. Clone
git clone git@github.com:kadam-x/vol-surface-pipeline.git
cd vol-surface-pipeline

# 2. Environment variables
cp .env.example .env
# FRED API key optional — runs with fallback rate if omitted

# 3. Build and start
docker compose build && docker compose up -d

# 4. Wait for initialization (~20-30 sec)
docker compose logs airflow -f
# Wait for "Scheduler started" message
```

**Running the pipeline** — In Airflow UI (`http://localhost:8080`): `options_vol_surface_daily` DAG → toggle on → ▶ Trigger, or:

```bash
docker exec -it vol-surface-airflow airflow dags trigger options_vol_surface_daily
```

**Checking data:**

```bash
docker exec -it vol-surface-airflow python3 -c "
import duckdb
conn = duckdb.connect('/data/duckdb/vol_surface.db', read_only=True)
print('rows:', conn.execute('SELECT COUNT(*) FROM fact_options_snapshot').fetchone()[0])
print('symbols:', conn.execute('SELECT symbol FROM dim_ticker').fetchall())
"
```

```bash
curl http://localhost:8000/health
curl http://localhost:8000/vol-surface/SPY
```

---

## Services

| Service | URL | Credentials |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| FastAPI | http://localhost:8000/docs | — |
| Grafana | http://localhost:3000 | admin / admin |
| MinIO | http://localhost:9001 | minioadmin / minioadmin |

---

## API Endpoints

| Endpoint | Description |
|---|---|
| `GET /health` | Service and DB status |
| `GET /tickers` | Available symbols |
| `GET /vol-surface/{ticker}` | Full IV surface |
| `GET /term-structure/{ticker}` | ATM IV by expiry |
| `GET /vol-smile/{ticker}/{expiry}` | Vol smile for one expiry |
| `GET /snapshots/{ticker}` | Available snapshot dates |

Optional query parameter: `?snapshot_date=YYYY-MM-DD`

---

## Data Model

Star schema: one fact table (`fact_options_snapshot`) and three dimension tables.

```
dim_ticker ──┐
              ├──► fact_options_snapshot ◄── dim_expiry
dim_strike ──┘
```

For detailed schema, design decisions, and ER diagram: [`docs/architecture.md § 2. Data Model`](docs/architecture.md)

---

## Project Structure

```
vol-surface-pipeline/
├── docker-compose.yml
├── .env.example
├── docs/
│   └── architecture.md        # Architecture, data model, design decisions
├── airflow/dags/
│   └── options_pipeline_dag.py
├── pipeline/
│   ├── ingestion/             # fetch_options.py, fetch_macro.py
│   ├── storage/               # minio_client.py
│   ├── transform/             # clean.py, iv_surface.py, load_duckdb.py
│   ├── serving/               # api.py
│   └── utils/                 # config.py
├── grafana/
├── queries/                   # 4 analytical SQL queries
└── tests/
    └── test_iv_surface.py
```

---

## Shutdown

```bash
docker compose down        # data persists
docker compose down -v     # full reset
```
