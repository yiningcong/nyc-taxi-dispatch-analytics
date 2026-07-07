# NYC Taxi Dispatch Analytics

Production-style dispatch analytics pipeline for ride-hailing operations.

This project keeps the same Python, Kafka, PostgreSQL, FastAPI, Airflow, and dbt stack while focusing only on vehicle dispatch analytics.

## Core Business Objectives

1. Demand Heatmap Analysis

- Output: hourly and zonal order density heatmap
- Table: `dispatch.zone_hotspots`
- Purpose: identify where demand concentrates by zone and hour

2. Supply-Demand Imbalance Alerts

- Output: real-time imbalance index dashboard feed
- Table: `dispatch.dispatch_demand_forecasts`
- Purpose: detect zone-level shortages and predicted wait spikes

3. Driver Earnings Optimization

- Output: driver earnings potential ranking table
- Table: `dispatch.driver_shift_assignments`
- Purpose: rank driver-zone shift recommendations by expected earnings

These objectives model the core marketplace matching loop used by Uber, Lyft, and DiDi style platforms.

## Architecture

```text
Kafka Events -> Ingestion (Postgres) -> Preprocessing -> Enrichment/Batch Analytics -> FastAPI
```

- Ingestion schema: raw trips, vehicles, drivers, ride requests
- Dispatch schema: hotspots, forecasts, recommendations, shift assignments
- orchestration pattern: command-based DB interface + `@run_with_io` pipelines

## Quick Start

```bash
# from repo root
poetry env use 3.14
poetry install --with dev --no-root

# use project virtualenv in this shell
source .venv/bin/activate

# one-time project bootstrap
make bootstrap

# terminal 1
make run-consumer

# terminal 2
make seed-data

# terminal 3
make api-run

# verify
curl http://localhost:8000/health
```

If you prefer not to activate the virtualenv, run commands through Poetry:

```bash
poetry run pytest tests/workflow1/
poetry run python -m src.kafka_consumer.consumer
```

## Main APIs

- `GET /health`
- `GET /trips`
- `GET /trips/{trip_id}`
- `GET /dispatch/stats`
- `GET /analytics/stats`

Swagger docs: `http://localhost:8000/docs`

## Developer Commands

```bash
make lint
make format
make test
make dbt-run
make dbt-test
```

## Project Layout

```text
src/
  api/
  batch_analytics/
  config/
  db_interface/
  enrichment/
  kafka_consumer/
  models/
  preprocessing/
  utils/
tests/
```
