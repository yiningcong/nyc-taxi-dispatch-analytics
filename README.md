# energy-data-pipeline

## Overview: High-Level Architecture
┌─────────────────────┐
│  Kafka (Masterdata) │ ← CREATE events: Building, Address, Meter
└──────────┬──────────┘
           │
           ▼
┌─────────────────────────────────┐
│ Python Kafka Consumer Service   │
│ (Listens to events)             │
└─────────────┬───────────────────┘
              │
              ▼
┌──────────────────────────────────────┐
│ PostgreSQL - Ingestion Schema        │
│ (raw_buildings, raw_addresses, etc)  │
└──────────────┬───────────────────────┘
               │
               ▼
┌──────────────────────────────────────┐
│ dbt - Transformations                │
│ Staging → Preprocessed → Marts       │
└──────────────┬───────────────────────┘
               │
               ▼
┌──────────────────────────────────────┐
│ PostgreSQL - Analytics Schema        │
│ (dim_buildings, fact_meter_readings) │
└──────────────────────────────────────┘

## Complete Project Structure
energy-data-pipeline/          # GitHub repo name
│
├── .github/
│   ├── workflows/
│   │   ├── ci.yml            # Python tests, linting, dbt testing
│   │   └── docker-build.yml  # Build & push Docker images
│   └── copilot-instructions.md
│
├── src/
│   ├── __init__.py
│   ├── config/
│   │   ├── settings.py       # Environment, DB config
│   │   └── enums.py          # Constants, enums
│   │
│   ├── models/
│   │   ├── sqlalchemy_models.py  # ORM definitions (RawBuilding, RawAddress, etc.)
│   │   └── schemas.py            # Pydantic models for validation
│   │
│   ├── kafka_consumer/
│   │   ├── __init__.py
│   │   ├── consumer.py       # Kafka consumer service
│   │   ├── message_handler.py # Routing logic (Building → handler_building, etc.)
│   │   └── handlers/
│   │       ├── building_handler.py
│   │       ├── address_handler.py
│   │       └── meter_handler.py
│   │
│   ├── pipelines/
│   │   ├── __init__.py
│   │   ├── data_validation.py    # Schema validation logic
│   │   └── data_quality.py       # Quality checks (nulls, dupes, ranges)
│   │
│   ├── db_interface/
│   │   ├── __init__.py
│   │   ├── interface.py          # Database operations (insert, upsert)
│   │   └── migrations.py         # Schema migrations
│   │
│   └── utils/
│       ├── logging.py            # Structured logging
│       ├── errors.py             # Custom exceptions
│       └── helpers.py
│
├── dbt_transformations/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   │
│   ├── models/
│   │   ├── staging/
│   │   │   ├── schema.yml
│   │   │   ├── stg_buildings.sql
│   │   │   ├── stg_addresses.sql
│   │   │   └── stg_meters.sql
│   │   │
│   │   ├── marts/
│   │   │   ├── schema.yml
│   │   │   ├── dim_buildings.sql      # Dimension table
│   │   │   ├── dim_addresses.sql
│   │   │   └── fact_meter_readings.sql # Fact table
│   │   │
│   │   └── macros/
│   │       ├── generate_surrogate_key.sql
│   │       ├── data_quality_tests.sql
│   │       └── apply_standard_filters.sql
│   │
│   ├── tests/
│   │   ├── unit/
│   │   │   └── test_fact_meter_readings.yml
│   │   │
│   │   └── data/
│   │       ├── not_null_tests.yml
│   │       └── relationships.yml
│   │
│   └── seeds/
│       └── test_buildings.csv  # Static test data
│
├── tests/
│   ├── conftest.py             # Pytest fixtures (DB, Kafka mock, etc.)
│   ├── testing_utils.py
│   │
│   ├── unit/
│   │   ├── test_message_handler.py
│   │   ├── test_data_validation.py
│   │   └── test_data_quality.py
│   │
│   ├── integration/
│   │   ├── test_kafka_ingestion.py    # Mock Kafka + DB verification
│   │   ├── test_end_to_end.py         # Full pipeline test
│   │   └── test_db_interface.py
│   │
│   └── fixtures/
│       ├── sample_kafka_messages.py
│       └── test_data.sql
│
├── scripts/
│   ├── debug_kafka_consumer.py   # Local debugging script
│   ├── seed_test_data.py         # Populate ingestion layer for testing
│   ├── validate_pipeline.py      # Run all checks
│   └── migrations/
│       └── 001_initial_schema.sql
│
├── docker/
│   ├── Dockerfile.consumer      # Kafka consumer service
│   ├── Dockerfile.dbt           # dbt runner
│   └── wait-for-postgres.sh
│
├── docker-compose.yml            # Local dev: Kafka, Postgres, ZooKeeper
├── .dockerignore
├── .gitignore
├── .pre-commit-config.yaml       # Ruff, sqlfluff, yamllint
├── pyproject.toml                # Poetry, pytest, coverage config
├── Makefile                      # Common commands
├── README.md                     # Architecture + setup guide
└── CONTRIBUTING.md               # Guidelines for portfolio reviewers
