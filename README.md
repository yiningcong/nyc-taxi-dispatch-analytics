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
energy-data-pipeline/
├── src/
│   ├── config/                 # Settings & configuration
│   │   ├── settings.py         Pydantic BaseSettings
│   │   ├── enums.py            Type-safe enums
│   │   └── __init__.py         Package export
│   │
│   ├── models/
│   │   ├── schemas.py          Kafka event validation (Pydantic)
│   │   ├── sqlalchemy_models.py ORM definitions
│   │   └── __init__.py         Package export
│   │
│   ├── db_interface/
│   │   ├── interface.py        Database operations (insert, verify, query)
│   │   └── __init__.py         Package export
│   │
│   ├── kafka_consumer/
│   │   ├── consumer.py         Kafka consumer service (graceful shutdown)
│   │   ├── message_handler.py  Event routing & handlers
│   │   └── __init__.py         Package export
│   │
│   ├── utils/
│   │   ├── logging.py          Structured JSON logging
│   │   └── __init__.py         Package export
│   │
│   └── __init__.py             App version
│
├── tests/
│   ├── conftest.py             Pytest fixtures
│   ├── integration/
│   │   └── test_ingestion.py   Full integration tests
│   └── __init__.py
│
├── scripts/
│   └── 001_initial_schema.sql  Database schema initialization
│
├── docker-compose.yml          Local environment (Postgres, Kafka, Zookeeper)
├── Makefile                    Common commands
├── .env.example                Environment template
├── pyproject.toml              
└── README.md                   