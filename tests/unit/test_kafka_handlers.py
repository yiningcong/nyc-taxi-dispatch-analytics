"""Unit tests for Kafka message handlers.

Tests the handler functions in isolation — no real Kafka, no real database.
DBInterface is mocked so tests run fast and deterministically.

Pattern:
  - Arrange: build a valid Kafka payload dict
  - Act:     call the handler function directly
  - Assert:  verify DBInterface.bulk_write was called with the right data
"""

from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.kafka_consumer.message_handler import (
    handle_dispatch_requested,
    handle_driver_status,
    handle_taxi_trip_created,
    handle_vehicle_status,
    route_and_handle,
)
from src.models.schemas import (
    DispatchRequestEventSchema,
    DriverStatusEventSchema,
    TaxiTripEventSchema,
    VehicleStatusEventSchema,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_db():
    """Mock DBInterface — records calls to bulk_write."""
    db = MagicMock()
    db.bulk_write.return_value = None
    return db


# ---------------------------------------------------------------------------
# Schema validation unit tests
# ---------------------------------------------------------------------------


class TestSchemaValidation:
    def test_valid_trip_event(self, sample_trip_payload):
        msg = TaxiTripEventSchema(**sample_trip_payload)
        assert msg.trip_id == "test-trip-001"
        assert msg.fare_amount == 18.50
        assert msg.tip_amount == 3.70

    def test_trip_negative_fare_rejected(self, sample_trip_payload):
        sample_trip_payload["fare_amount"] = -5.0
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            TaxiTripEventSchema(**sample_trip_payload)

    def test_trip_passenger_count_out_of_range(self, sample_trip_payload):
        sample_trip_payload["passenger_count"] = 0
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            TaxiTripEventSchema(**sample_trip_payload)

    def test_valid_vehicle_event(self, sample_vehicle_payload):
        msg = VehicleStatusEventSchema(**sample_vehicle_payload)
        assert msg.vehicle_id == "veh-001"
        assert msg.status == "available"

    def test_valid_driver_event(self, sample_driver_payload):
        msg = DriverStatusEventSchema(**sample_driver_payload)
        assert msg.driver_id == "drv-001"
        assert msg.status == "active"

    def test_valid_dispatch_event(self, sample_dispatch_payload):
        msg = DispatchRequestEventSchema(**sample_dispatch_payload)
        assert msg.request_id == "req-001"
        assert msg.urgency_score == 0.85

    def test_dispatch_urgency_above_1_rejected(self, sample_dispatch_payload):
        sample_dispatch_payload["urgency_score"] = 1.5
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            DispatchRequestEventSchema(**sample_dispatch_payload)


# ---------------------------------------------------------------------------
# Handler unit tests — mock DB, no real Postgres
# ---------------------------------------------------------------------------


class TestTaxiTripHandler:
    def test_handle_trip_calls_bulk_write(self, sample_trip_payload, mock_db):
        result = handle_taxi_trip_created(
            TaxiTripEventSchema(**sample_trip_payload), mock_db
        )
        assert result is True
        mock_db.bulk_write.assert_called_once()

    def test_handle_trip_writes_correct_entity(self, sample_trip_payload, mock_db):
        handle_taxi_trip_created(TaxiTripEventSchema(**sample_trip_payload), mock_db)
        entity_name = mock_db.bulk_write.call_args[0][0]
        assert entity_name == "TaxiTrip"

    def test_handle_trip_writes_correct_fields(self, sample_trip_payload, mock_db):
        handle_taxi_trip_created(TaxiTripEventSchema(**sample_trip_payload), mock_db)
        df: pd.DataFrame = mock_db.bulk_write.call_args[0][1]
        assert df["trip_id"].iloc[0] == "test-trip-001"
        assert df["pickup_zone"].iloc[0] == "Manhattan"
        assert df["dropoff_zone"].iloc[0] == "Brooklyn"
        assert float(df["fare_amount"].iloc[0]) == 18.50

    def test_handle_trip_returns_false_on_db_error(self, sample_trip_payload, mock_db):
        mock_db.bulk_write.side_effect = Exception("DB connection lost")
        result = handle_taxi_trip_created(
            TaxiTripEventSchema(**sample_trip_payload), mock_db
        )
        assert result is False


class TestVehicleHandler:
    def test_handle_vehicle_calls_bulk_write(self, sample_vehicle_payload, mock_db):
        result = handle_vehicle_status(
            VehicleStatusEventSchema(**sample_vehicle_payload), mock_db
        )
        assert result is True
        mock_db.bulk_write.assert_called_once()

    def test_handle_vehicle_writes_correct_entity(
        self, sample_vehicle_payload, mock_db
    ):
        handle_vehicle_status(
            VehicleStatusEventSchema(**sample_vehicle_payload), mock_db
        )
        entity_name = mock_db.bulk_write.call_args[0][0]
        assert entity_name == "VehicleProfile"

    def test_handle_vehicle_writes_correct_zone(self, sample_vehicle_payload, mock_db):
        handle_vehicle_status(
            VehicleStatusEventSchema(**sample_vehicle_payload), mock_db
        )
        df: pd.DataFrame = mock_db.bulk_write.call_args[0][1]
        assert df["current_zone"].iloc[0] == "Manhattan"
        assert df["status"].iloc[0] == "available"


class TestDriverHandler:
    def test_handle_driver_calls_bulk_write(self, sample_driver_payload, mock_db):
        result = handle_driver_status(
            DriverStatusEventSchema(**sample_driver_payload), mock_db
        )
        assert result is True
        mock_db.bulk_write.assert_called_once()

    def test_handle_driver_writes_correct_entity(self, sample_driver_payload, mock_db):
        handle_driver_status(DriverStatusEventSchema(**sample_driver_payload), mock_db)
        entity_name = mock_db.bulk_write.call_args[0][0]
        assert entity_name == "DriverProfile"


class TestDispatchHandler:
    def test_handle_dispatch_calls_bulk_write(self, sample_dispatch_payload, mock_db):
        result = handle_dispatch_requested(
            DispatchRequestEventSchema(**sample_dispatch_payload), mock_db
        )
        assert result is True
        mock_db.bulk_write.assert_called_once()

    def test_handle_dispatch_writes_correct_entity(
        self, sample_dispatch_payload, mock_db
    ):
        handle_dispatch_requested(
            DispatchRequestEventSchema(**sample_dispatch_payload), mock_db
        )
        entity_name = mock_db.bulk_write.call_args[0][0]
        assert entity_name == "RideRequest"

    def test_handle_dispatch_writes_correct_zone(
        self, sample_dispatch_payload, mock_db
    ):
        handle_dispatch_requested(
            DispatchRequestEventSchema(**sample_dispatch_payload), mock_db
        )
        df: pd.DataFrame = mock_db.bulk_write.call_args[0][1]
        assert df["request_zone"].iloc[0] == "Manhattan"
        assert float(df["urgency_score"].iloc[0]) == 0.85


# ---------------------------------------------------------------------------
# Router tests — verify correct handler is dispatched per event_type
# ---------------------------------------------------------------------------


class TestMessageRouter:
    def test_routes_taxi_trip(self, sample_trip_payload, mock_db):
        result = route_and_handle(
            sample_trip_payload["event_type"], sample_trip_payload, mock_db
        )
        assert result is True
        mock_db.bulk_write.assert_called_once()

    def test_routes_vehicle_status(self, sample_vehicle_payload, mock_db):
        result = route_and_handle(
            sample_vehicle_payload["event_type"], sample_vehicle_payload, mock_db
        )
        assert result is True

    def test_routes_driver_status(self, sample_driver_payload, mock_db):
        result = route_and_handle(
            sample_driver_payload["event_type"], sample_driver_payload, mock_db
        )
        assert result is True

    def test_routes_dispatch_request(self, sample_dispatch_payload, mock_db):
        result = route_and_handle(
            sample_dispatch_payload["event_type"], sample_dispatch_payload, mock_db
        )
        assert result is True

    def test_unknown_event_type_returns_false(self, mock_db):
        result = route_and_handle(
            "unknown.event", {"event_type": "unknown.event"}, mock_db
        )
        assert result is False
        mock_db.bulk_write.assert_not_called()

    def test_malformed_payload_returns_false(self, mock_db):
        # trip event missing required fields
        result = route_and_handle(
            "taxi.trip.created", {"event_type": "taxi.trip.created"}, mock_db
        )
        assert result is False
        mock_db.bulk_write.assert_not_called()
