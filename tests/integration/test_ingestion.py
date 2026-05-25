"""Integration tests for Kafka message ingestion."""

import pytest
from sqlalchemy import text
from src.kafka_consumer.message_handler import (
    handle_building_created,
    handle_address_created,
    handle_meter_reading,
    route_and_handle,
)
from src.models.schemas import (
    BuildingEventSchema,
    AddressEventSchema,
    MeterReadingEventSchema,
)


class TestBuildingIngestion:
    """Test suite for building event ingestion."""

    def test_building_created_successful_insert(
        self, test_db_interface, sample_building_payload
    ):
        """Test: Building message → inserted to raw_buildings table."""
        # Arrange
        message = BuildingEventSchema(**sample_building_payload)

        # Act
        success = handle_building_created(message, test_db_interface)

        # Assert
        assert success is True

        # Verify in database
        session = test_db_interface.SessionLocal()
        result = session.execute(
            text(
                """
                SELECT building_id, name, building_type FROM ingestion.raw_buildings
                WHERE building_id = :building_id
            """
            ),
            {"building_id": "BLDG-TEST-001"},
        ).fetchone()
        session.close()

        assert result is not None
        assert result[0] == "BLDG-TEST-001"
        assert result[1] == "Test Building"
        assert result[2] == "office"

    def test_building_upsert_on_duplicate(
        self, test_db_interface, sample_building_payload
    ):
        """Test: Duplicate building_id updates existing record (idempotency)."""
        # Insert first time
        msg1 = BuildingEventSchema(**sample_building_payload)
        handle_building_created(msg1, test_db_interface)

        # Update with different name
        sample_building_payload["name"] = "Updated Building Name"
        msg2 = BuildingEventSchema(**sample_building_payload)
        handle_building_created(msg2, test_db_interface)

        # Verify only one record exists with new name
        session = test_db_interface.SessionLocal()
        result = session.execute(
            text(
                """
                SELECT COUNT(*), MAX(name) FROM ingestion.raw_buildings
                WHERE building_id = :building_id
            """
            ),
            {"building_id": "BLDG-TEST-001"},
        ).fetchone()
        session.close()

        assert result[0] == 1  # Only one record
        assert result[1] == "Updated Building Name"  # Updated name


class TestAddressIngestion:
    """Test suite for address event ingestion."""

    def test_address_created_successful_insert(
        self, test_db_interface, sample_address_payload
    ):
        """Test: Address message → inserted to raw_addresses table."""
        # Arrange
        message = AddressEventSchema(**sample_address_payload)

        # Act
        success = handle_address_created(message, test_db_interface)

        # Assert
        assert success is True

        # Verify in database
        session = test_db_interface.SessionLocal()
        result = session.execute(
            text(
                """
                SELECT address_id, building_id, street, city, postal_code
                FROM ingestion.raw_addresses
                WHERE address_id = :address_id
            """
            ),
            {"address_id": "ADDR-TEST-001"},
        ).fetchone()
        session.close()

        assert result is not None
        assert result[0] == "ADDR-TEST-001"
        assert result[1] == "BLDG-TEST-001"
        assert result[2] == "123 Main Street"
        assert result[3] == "New York"
        assert result[4] == "10001"


class TestMeterReadingIngestion:
    """Test suite for meter reading event ingestion."""

    def test_meter_reading_successful_insert(
        self, test_db_interface, sample_meter_payload
    ):
        """Test: Meter reading message → inserted to raw_meter_readings table."""
        # Arrange
        message = MeterReadingEventSchema(**sample_meter_payload)

        # Act
        success = handle_meter_reading(message, test_db_interface)

        # Assert
        assert success is True

        # Verify in database
        session = test_db_interface.SessionLocal()
        result = session.execute(
            text(
                """
                SELECT meter_id, building_id, consumption_kwh
                FROM ingestion.raw_meter_readings
                WHERE meter_id = :meter_id
            """
            ),
            {"meter_id": "MTR-TEST-001"},
        ).fetchone()
        session.close()

        assert result is not None
        assert result[0] == "MTR-TEST-001"
        assert result[1] == "BLDG-TEST-001"
        assert float(result[2]) == 1500.50


class TestMessageRouting:
    """Test suite for message routing logic."""

    def test_route_and_handle_building_event(
        self, test_db_interface, sample_building_payload
    ):
        """Test: route_and_handle correctly routes building event."""
        success = route_and_handle(
            "building.created", sample_building_payload, test_db_interface
        )
        assert success is True

        # Verify record exists
        count = test_db_interface.count_records("ingestion", "raw_buildings")
        assert count == 1

    def test_route_and_handle_all_events(
        self,
        test_db_interface,
        sample_building_payload,
        sample_address_payload,
        sample_meter_payload,
    ):
        """Test: route_and_handle processes all event types."""
        # Process building
        success_building = route_and_handle(
            "building.created", sample_building_payload, test_db_interface
        )
        assert success_building is True

        # Process address
        success_address = route_and_handle(
            "address.created", sample_address_payload, test_db_interface
        )
        assert success_address is True

        # Process meter reading
        success_meter = route_and_handle(
            "meter.reading", sample_meter_payload, test_db_interface
        )
        assert success_meter is True

        # Verify all records exist
        assert test_db_interface.count_records("ingestion", "raw_buildings") == 1
        assert test_db_interface.count_records("ingestion", "raw_addresses") == 1
        assert test_db_interface.count_records("ingestion", "raw_meter_readings") == 1

    def test_route_and_handle_invalid_event_type(self, test_db_interface):
        """Test: route_and_handle handles unknown event type gracefully."""
        payload = {"event_type": "invalid.event", "data": "test"}
        success = route_and_handle("invalid.event", payload, test_db_interface)
        assert success is False


class TestDataValidation:
    """Test suite for Kafka message validation."""

    def test_building_message_validation_success(self, sample_building_payload):
        """Test: Valid building message passes validation."""
        message = BuildingEventSchema(**sample_building_payload)
        assert message.building_id == "BLDG-TEST-001"
        assert message.name == "Test Building"

    def test_building_message_validation_missing_name(self, sample_building_payload):
        """Test: Building message without name fails validation."""
        del sample_building_payload["name"]
        with pytest.raises(Exception):  # Pydantic ValidationError
            BuildingEventSchema(**sample_building_payload)

    def test_meter_reading_negative_consumption(self, sample_meter_payload):
        """Test: Meter reading with negative consumption fails validation."""
        sample_meter_payload["consumption_kwh"] = -100
        with pytest.raises(Exception):  # Pydantic ValidationError
            MeterReadingEventSchema(**sample_meter_payload)

    def test_address_postal_code_normalization(self, sample_address_payload):
        """Test: Postal code is normalized to uppercase."""
        sample_address_payload["postal_code"] = "nY 10001"
        message = AddressEventSchema(**sample_address_payload)
        assert message.postal_code == "NY 10001"
