"""Kafka event routing and handler orchestration."""

from pydantic import ValidationError
from src.models.schemas import (
    BuildingEventSchema,
    AddressEventSchema,
    MeterReadingEventSchema,
    validate_kafka_message,
)
from src.utils.logging import logger
from typing import Callable, Dict, Any
from src.db_interface import DBInterface


# Handler function signatures
def handle_building_created(
    message: BuildingEventSchema, db_interface: DBInterface
) -> bool:
    try:
        record_id = db_interface.insert_building(
            building_id=message.building_id,
            name=message.name,
            building_type=message.building_type,
        )
        # Verify insertion
        is_verified = db_interface.verify_record_exists(
            "ingestion", "raw_buildings", record_id
        )
        if not is_verified:
            raise Exception(f"Failed to verify building insertion: {record_id}")

        logger.info(
            f"Building processed successfully",
            extra={
                "extra_fields": {
                    "event_type": "building.created",
                    "building_id": message.building_id,
                }
            },
        )
        return True

    except Exception as e:
        logger.error(f"Error handling building.created: {e}")
        return False


def handle_address_created(
    message: AddressEventSchema, db_interface: DBInterface
) -> bool:
    try:
        record_id = db_interface.insert_address(
            address_id=message.address_id,
            building_id=message.building_id,
            street=message.street,
            city=message.city,
            postal_code=message.postal_code,
            country=message.country,
        )
        # Verify insertion
        is_verified = db_interface.verify_record_exists(
            "ingestion", "raw_addresses", record_id
        )
        if not is_verified:
            raise Exception(f"Failed to verify address insertion: {record_id}")

        logger.info(
            f"Address processed successfully",
            extra={
                "extra_fields": {
                    "event_type": "address.created",
                    "address_id": message.address_id,
                    "building_id": message.building_id,
                }
            },
        )
        return True
    except Exception as e:
        logger.error(f"Error handling address.created:{e}")
        return False


def handle_meter_reading(
    message: MeterReadingEventSchema, db_interface: DBInterface
) -> bool:
    """Process meter.created event."""
    try:
        record_id = db_interface.insert_meter_reading(
            meter_id=message.meter_id,
            building_id=message.building_id,
            reading_date=message.reading_date,
            consumption_kwh=message.consumption_kwh,
            unit=message.unit,
        )
        # Verify insertion
        is_verified = db_interface.verify_record_exists(
            "ingestion", "raw_meter_readings", record_id
        )
        if not is_verified:
            raise Exception(f"Failed to verify meter reading insertion: {record_id}")

        logger.info(
            f"Meter reading processed successfully",
            extra={
                "extra_fields": {
                    "event_type": "meter.reading",
                    "meter_id": message.meter_id,
                    "building_id": message.building_id,
                    "consumption_kwh": message.consumption_kwh,
                }
            },
        )
        return True
    except Exception as e:
        logger.error(f"Error handling meter.created:{e}")
        return False


# Event type to handler mapping
MESSAGE_HANDLERS = {
    "building.created": (BuildingEventSchema, handle_building_created),
    "address.created": (AddressEventSchema, handle_address_created),
    "meter.reading": (MeterReadingEventSchema, handle_meter_reading),
}


def route_and_handle(event_type: str, payload: dict, db_interface) -> bool:
    """Route message to appropriate handler and execute.

    Args:
        event_type: Type of event
        payload: Raw message payload
        db_interface: Database interface instance

    Returns:
        True if processing successful, False otherwise
    """
    if event_type not in MESSAGE_HANDLERS:
        logger.warning(f"Unknown event_type: {event_type}")
        return False

    schema_class, handler_func = MESSAGE_HANDLERS[event_type]

    try:
        # Validate message against schema
        message = validate_kafka_message(payload, event_type)
        logger.info(
            f"Message validated",
            extra={
                "extra_fields": {
                    "event_type": event_type,
                }
            },
        )

        # Execute handler
        success = handler_func(message, db_interface)
        return success

    except ValidationError as e:
        logger.error(f"Validation failed for {event_type}: {e.json()}")
        return False
    except Exception as e:
        logger.error(f"Unexpected error processing {event_type}: {e}", exc_info=True)
        return False
