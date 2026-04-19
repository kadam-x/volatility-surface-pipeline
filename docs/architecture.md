# Technical Documentation — Equity Derivatives IV Surface Pipeline

---

## Table of Contents

1. [Architecture and Rationale](#1-architecture-and-rationale)
2. [Data Model — Star Schema](#2-data-model--star-schema)
3. [Data Sources](#3-data-sources)
4. [Transformation Pipeline](#4-transformation-pipeline)
5. [Orchestration](#5-orchestration)
6. [Data Serving](#6-data-serving)
7. [Infrastructure](#7-infrastructure)
8. [Pipeline Execution Results](#8-pipeline-execution-results)

---

## 1. Architecture and Rationale

The pipeline is organized into six logical layers: ingestion → raw storage → transformation → data warehouse → serving → visualization. The layers are deliberately loosely coupled: any layer can be replaced without requiring changes to the others.

![Pipeline architecture](pics/pipeline.png)

### Tool Selection Rationale

**MinIO** — S3-compatible object storage for the raw landing zone. In real production environments, raw data goes to object storage, not the filesystem. MinIO replicates this locally; migration to AWS S3 is possible by swapping the connection string.

**DuckDB** — analytical data warehouse. Embedded, serverless solution with native Parquet support and fast analytical queries. The star schema is defined in SQL with FK relationships. The schema can be ported to Snowflake or BigQuery with minimal modifications.

**Apache Airflow** — industry-standard orchestration tool, with DAG-based dependency management, scheduling, and re-runnability. The pipeline is idempotent: re-running for the same `snapshot_date` handles duplicates via delete + re-insert.

**FastAPI** — async Python REST framework. In quant/fintech environments, analytical data is typically consumed via API by downstream systems, not direct DB connection — the architecture follows this pattern.

**SciPy Brent method** — Black-Scholes inversion cannot be done in closed form, so a numeric root finder is required. The Brent method is guaranteed to converge if the root is within the interval, and is more robust than the alternative Newton-Raphson method, which may diverge for deep ITM/OTM options.

---

## 2. Data Model — Star Schema

```
                    ┌─────────────┐
                    │  dim_ticker │
                    │─────────────│
                    │ ticker_id PK│
                    │ symbol      │
                    │ sector      │
                    │ exchange    │
                    └──────┬──────┘
                           │
┌─────────────┐     ┌──────▼──────────────────┐     ┌─────────────┐
│  dim_expiry │     │  fact_options_snapshot  │     │  dim_strike │
│─────────────│     │─────────────────────────│     │─────────────│
│ expiry_id PK│◄────│ snapshot_id PK          │────►│ strike_id PK│
│ expiry_date │     │ ticker_id FK            │     │ strike_price│
│ days_to_exp │     │ expiry_id FK            │     │ moneyness   │
│ expiry_buck │     │ strike_id FK            │     └─────────────┘
└─────────────┘     │ option_type             │
                    │ implied_vol             │
                    │ last_price / mid_price  │
                    │ bid / ask               │
                    │ volume / open_interest  │
                    │ underlying_price        │
                    │ risk_free_rate          │
                    │ snapshot_date           │
                    └─────────────────────────┘
```

### Design Decisions

**Snapshot-based fact table:** `fact_options_snapshot` contains daily snapshots — each run inserts a new `snapshot_date` value, preserving prior days. This enables IV time-series analysis.

**`dim_expiry` — pre-computed fields:** `days_to_expiry` and `expiry_bucket` (near/mid/far) are computed at load time, not query time. This reduces query complexity and speeds up term structure computation.

**`dim_strike` — moneyness bucket:** ITM/ATM/OTM classification is computed relative to the underlying price, depending on option type (call and put logic is mirrored), then stored.

---

## 3. Data Sources

### yfinance — option chain

The yfinance library wraps the Yahoo Finance API. Each run fetches all calls and puts, for all expiries and strike levels, in semi-structured JSON format, which we convert to a Pandas DataFrame.

Retrieved fields: `strike`, `expiry_date`, `lastPrice`, `bid`, `ask`, `volume`, `openInterest`  
Symbol: **SPY** (S&P 500 ETF) — the most liquid options market, stable data quality.

### FRED API — risk-free rate

US 10-year Treasury yield (DGS10 series) for Black-Scholes calculation. If the API is unavailable, the pipeline continues with a configurable fallback value (default: 4.5%).

---

## 4. Transformation Pipeline

### Data Cleaning (`clean.py`)

- **Null handling:** rows with missing `strike`, `last_price`, or `underlying_price` are deleted
- **Type conversion:** all numeric fields are converted via `pd.to_numeric(..., errors='coerce')`
- **Mid price:** `(bid + ask) / 2`, fallback to `last_price` if bid/ask is zero
- **Expired options:** rows with `days_to_expiry <= 0` are deleted
- **Bucket addition:** computing moneyness and expiry buckets

### Implied Volatility Calculation (`iv_surface.py`)

Inverting the Black-Scholes equation using SciPy's `brentq` root-finding algorithm, row by row:

1. **Intrinsic value check** — if market price is below intrinsic value (arbitrage), the row is deleted
2. **Bracket check** — if there is no root in the `[1e-6, 20.0]` interval, the row is deleted
3. **Brent method** — guaranteed convergence
4. **Sanity filter** — IV below 1% or above 500% is deleted (likely bad quote)

### Aggregation

The `/term-structure` endpoint averages IV values at the `expiry_bucket` level for ATM options — this is the industry-standard volatility term structure curve.

---

## 5. Orchestration

The `options_vol_surface_daily` DAG runs weekdays at 18:00 UTC:

![Airflow DAG — successful run](pics/airflow-dag.png)

**Idempotency:** the `load_duckdb` task deletes fact rows for the given `snapshot_date` before running, then re-inserts — no duplicates on re-run.

**Validation:** the `validate_data_quality` task checks that the IV calculation success rate is at least 50%. If not, the DAG run ends with error.

---

## 6. Data Serving

### REST API Endpoints

| Endpoint | Description |
|---|---|
| `GET /health` | Service and DB status |
| `GET /tickers` | List of available symbols |
| `GET /vol-surface/{ticker}` | Full IV surface |
| `GET /term-structure/{ticker}` | ATM IV by expiry |
| `GET /vol-smile/{ticker}/{expiry}` | Vol smile for one expiry |
| `GET /snapshots/{ticker}` | Available snapshot dates |

Optional query parameter: `?snapshot_date=YYYY-MM-DD`

### Grafana Dashboard

The Infinity datasource queries the FastAPI endpoints directly. Three panels:

- **Vol Smile** — IV as a function of strike (XY chart)
- **Term Structure** — ATM IV by expiry bucket (bar chart)
- **IV Surface heatmap** — moneyness vs expiry bucket, color = IV value

### Analytical Queries (`queries/`)

**ATM vol time series** (`atm_vol_timeseries.sql`)
```sql
SELECT
    f.snapshot_date,
    dt.symbol,
    AVG(f.implied_vol) AS atm_iv
FROM fact_options_snapshot f
JOIN dim_ticker dt ON f.ticker_id = dt.ticker_id
JOIN dim_strike ds ON f.strike_id = ds.strike_id
WHERE ds.moneyness_bucket = 'ATM'
  AND f.implied_vol IS NOT NULL
GROUP BY f.snapshot_date, dt.symbol
ORDER BY f.snapshot_date, dt.symbol;
```

**Vol smile** (`vol_smile.sql`)
```sql
SELECT
    ds.strike_price,
    ds.moneyness_bucket,
    f.option_type,
    f.implied_vol,
    f.bid,
    f.ask
FROM fact_options_snapshot f
JOIN dim_ticker dt ON f.ticker_id = dt.ticker_id
JOIN dim_strike ds ON f.strike_id = ds.strike_id
JOIN dim_expiry de ON f.expiry_id = de.expiry_id
WHERE dt.symbol = 'SPY'
  AND de.expiry_date = '2026-04-17'
  AND f.snapshot_date = '2026-04-12'
  AND f.implied_vol IS NOT NULL
ORDER BY ds.strike_price;
```

**Cross-ticker összehasonlítás** (`cross_ticker_comparison.sql`)
```sql
SELECT
    dt.symbol,
    de.expiry_bucket,
    AVG(f.implied_vol) AS avg_iv,
    MIN(f.implied_vol) AS min_iv,
    MAX(f.implied_vol) AS max_iv
FROM fact_options_snapshot f
JOIN dim_ticker dt ON f.ticker_id = dt.ticker_id
JOIN dim_strike ds ON f.strike_id = ds.strike_id
JOIN dim_expiry de ON f.expiry_id = de.expiry_id
WHERE ds.moneyness_bucket = 'ATM'
  AND f.implied_vol IS NOT NULL
  AND f.snapshot_date = (SELECT MAX(snapshot_date) FROM fact_options_snapshot)
GROUP BY dt.symbol, de.expiry_bucket
ORDER BY dt.symbol, de.expiry_bucket;
```

**Term structure** (`term_structure.sql`)
```sql
SELECT
    de.expiry_bucket,
    de.days_to_expiry,
    de.expiry_date,
    AVG(f.implied_vol) AS avg_atm_iv
FROM fact_options_snapshot f
JOIN dim_ticker dt ON f.ticker_id = dt.ticker_id
JOIN dim_strike ds ON f.strike_id = ds.strike_id
JOIN dim_expiry de ON f.expiry_id = de.expiry_id
WHERE dt.symbol = 'SPY'
  AND ds.moneyness_bucket = 'ATM'
  AND f.implied_vol IS NOT NULL
  AND f.snapshot_date = (SELECT MAX(snapshot_date) FROM fact_options_snapshot)
GROUP BY de.expiry_bucket, de.days_to_expiry, de.expiry_date
ORDER BY de.days_to_expiry;
```

---

## 7. Infrastructure

The entire environment can be started with a single command (`docker compose build && docker compose up -d`). Four services run under Docker Compose:

| Service | Image | Purpose |
|---|---|---|
| `airflow` | custom (apache/airflow:2.8.1) | Orchestration |
| `minio` | minio/minio:latest | Raw landing zone |
| `fastapi` | custom (python:3.11-slim) | REST API |
| `grafana` | grafana/grafana:latest | Dashboard |

The DuckDB file lives on a Docker volume (`duckdb_data`) — data persists across container restarts. All configuration is read from the `.env` file; there are no hardcoded values in the source code.

![MinIO landing zone — two snapshot dates in Parquet format](pics/minio.png)

---

## 8. Pipeline Execution Results

The pipeline ran successfully on two consecutive days (`2026-04-09`, `2026-04-12`). The DuckDB data warehouse contains **16,264 rows**, and the FastAPI health endpoint returns `{"status": "healthy", "db": "connected"}`.

The Grafana vol smile panel displays the SPY IV surface as a function of strike — the characteristic volatility skew is clearly visible: lower strikes have higher IV (put skew), which conforms to options market convention.

![Grafana — SPY vol smile dashboard](pics/grafana-dashboard.png)
