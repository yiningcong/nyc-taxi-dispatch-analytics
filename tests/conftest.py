"""Pytest configuration and fixtures for nyc-taxi-dispatch-analytics."""

import pytest
import os
import sys
from pathlib import Path
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError

# Ensure imports like `from src...` work even when project isn't installed as a package.
# To prevent error: "ModuleNotFoundError unless src is on sys.path." for "from src.db_interface.interface import DBInterface"
PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Because python only knows to look in:
# 1. The foler where this file is current in
# 2. Python's system folders
# Path(__file__): current folder,
# resolve(): make the path absolute,
# .parents[1]: go up 2 levels, or current.grandparent, "/nyc-taxi-dispatch-analytics/"
# .parents[0]: go up 1 levels, or current.parent, "/nyc-taxi-dispatch-analytics/tests"
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
# If not, add it to the BEGINNING of the search path
# Now python knows to look at the "/nyc-taxi-dispatch-analytics/" when doing importing

# Import NYC taxi fixtures for all tests
pytest_plugins = ["tests.fixtures.nyc_taxi_fixtures"]

# Test database URL
TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL",
    "postgresql://postgres:password@localhost:5433/dispatch_analytics_test",
)
# Admin URL for creating the test database (connects to 'postgres' default db)
_TEST_ADMIN_URL = "postgresql://postgres:password@localhost:5433/postgres"


def _ensure_test_database() -> None:
    """Create the test database if it doesn't already exist."""
    admin_engine = create_engine(_TEST_ADMIN_URL, isolation_level="AUTOCOMMIT")
    try:
        with admin_engine.connect() as conn:
            result = conn.execute(
                text(
                    "SELECT 1 FROM pg_database WHERE datname = 'dispatch_analytics_test'"
                )
            )
            if result.fetchone() is None:
                conn.execute(text("CREATE DATABASE dispatch_analytics_test"))
    finally:
        admin_engine.dispose()


@pytest.fixture(scope="session")
def test_engine():
    """Create test database engine (session-scoped).

    Auto-creates the dispatch_analytics_test database if it does not exist.
    """
    try:
        _ensure_test_database()
    except OperationalError:
        # PostgreSQL container may not be running; let the connection attempt
        # surface the error naturally when we try to connect below.
        pass

    engine = create_engine(TEST_DATABASE_URL)
    yield engine
    engine.dispose()


@pytest.fixture(scope="function")
def test_db_interface(test_engine):
    """Create DBInterface with fresh schema for each test.

    - Drops and recreates the ingestion schema
    - Applies bootstrap migration SQL (creates raw_taxi_trips etc.)
    - Yields a DBInterface connected to the test database
    - Cleans up after test
    """
    migration_path = (
        PROJECT_ROOT / "migrations" / "20260623103000_dispatch_demo_schema.sql"
    )
    schema_sql = migration_path.read_text()

    with test_engine.connect() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS ingestion CASCADE"))
        conn.execute(text("DROP SCHEMA IF EXISTS dispatch CASCADE"))
        conn.execute(text(schema_sql))
        conn.commit()

    from src.db_interface.interface import DBInterface

    db = DBInterface(TEST_DATABASE_URL)
    yield db
    db.close()


@pytest.fixture
def sample_building_payload():
    """Sample building.created Kafka message (kept for legacy tests)."""
    return {
        "event_type": "building.created",
        "building_id": "BLDG-TEST-001",
        "name": "Test Building",
        "building_type": "office",
        "created_at": "2026-05-20T10:00:00Z",
    }


@pytest.fixture
def sample_trip_payload():
    """Minimal valid taxi.trip.created Kafka message."""
    return {
        "event_type": "taxi.trip.created",
        "trip_id": "test-trip-001",
        "vehicle_id": "veh-001",
        "driver_id": "drv-001",
        "pickup_zone": "Manhattan",
        "dropoff_zone": "Brooklyn",
        "pickup_datetime": "2026-06-01T10:00:00+00:00",
        "dropoff_datetime": "2026-06-01T10:30:00+00:00",
        "passenger_count": 2,
        "trip_distance_miles": 5.2,
        "fare_amount": 18.50,
        "tip_amount": 3.70,
    }


@pytest.fixture
def sample_vehicle_payload():
    """Minimal valid vehicle.status Kafka message."""
    return {
        "event_type": "vehicle.status",
        "vehicle_id": "veh-001",
        "status": "available",
        "current_zone": "Manhattan",
        "available_at": "2026-06-01T09:55:00+00:00",
    }


@pytest.fixture
def sample_driver_payload():
    """Minimal valid driver.status Kafka message."""
    return {
        "event_type": "driver.status",
        "driver_id": "drv-001",
        "status": "active",
        "current_zone": "Manhattan",
    }


@pytest.fixture
def sample_dispatch_payload():
    """Minimal valid dispatch.requested Kafka message."""
    return {
        "event_type": "dispatch.requested",
        "request_id": "req-001",
        "request_zone": "Manhattan",
        "request_time": "2026-06-01T10:01:00+00:00",
        "expected_passenger_count": 2,
        "urgency_score": 0.85,
    }
