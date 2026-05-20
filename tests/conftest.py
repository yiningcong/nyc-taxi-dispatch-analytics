"""Pytest configuration and fixtures for energy-pipeline."""

import pytest
import os
from sqlalchemy import create_engine, text
from src.db_interface.interface import DBInterface

# Test database URL
TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL",
    "postgresql://postgres:password@localhost:5432/energy_pipeline_test",
)


@pytest.fixture(scope="session")
def test_engine():
    """Create test database engine (session-scoped)."""
    engine = create_engine(TEST_DATABASE_URL)
    yield engine
    engine.dispose()


@pytest.fixture(scope="function")
def test_db_interface(test_engine):
    """Create DBInterface with fresh schema for each test.

    - Drops and recreates the ingestion schema
    - Creates fresh tables
    - Clean up after test
    """
    # Drop schema if exists
    with test_engine.connect() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS ingestion CASCADE"))
        conn.commit()

    # Initialize schema
    with open("scripts/001_initial_schema.sql") as f:
        schema_sql = f.read()
        with test_engine.connect() as conn:
            conn.execute(text(schema_sql))
            conn.commit()

    # Create interface
    db = DBInterface(TEST_DATABASE_URL)

    yield db

    # Cleanup
    db.close()


@pytest.fixture
def sample_building_payload():
    """Sample building.created Kafka message."""
    return {
        "event_type": "building.created",
        "building_id": "BLDG-TEST-001",
        "name": "Test Building",
        "building_type": "office",
        "created_at": "2026-05-20T10:00:00Z",
    }


@pytest.fixture
def sample_address_payload():
    """Sample address.created Kafka message."""
    return {
        "event_type": "address.created",
        "address_id": "ADDR-TEST-001",
        "building_id": "BLDG-TEST-001",
        "street": "123 Main Street",
        "city": "New York",
        "postal_code": "10001",
        "country": "USA",
        "created_at": "2026-05-18T10:00:00Z",
    }


@pytest.fixture
def sample_meter_payload():
    """Sample meter.reading Kafka message."""
    return {
        "event_type": "meter.reading",
        "meter_id": "MTR-TEST-001",
        "building_id": "BLDG-TEST-001",
        "reading_date": "2026-05-18T10:00:00Z",
        "consumption_kwh": 1500.50,
        "unit": "kWh",
        "created_at": "2026-05-18T10:00:00Z",
    }


@pytest.fixture
def sample_building_schema_obj(sample_building_payload):
    """Create validated BuildingEventSchema instance."""
    from src.models.schemas import BuildingEventSchema

    return BuildingEventSchema(**sample_building_payload)


@pytest.fixture
def sample_address_schema_obj(sample_address_payload):
    """Create validated AddressEventSchema instance."""
    from src.models.schemas import AddressEventSchema

    return AddressEventSchema(**sample_address_payload)


@pytest.fixture
def sample_meter_schema_obj(sample_meter_payload):
    """Create validated MeterReadingEventSchema instance."""
    from src.models.schemas import MeterReadingEventSchema

    return MeterReadingEventSchema(**sample_meter_payload)
