"""Kafka event routing and handler orchestration for dispatch analytics."""

import pandas as pd
from pydantic import ValidationError

from src.db_interface import DBInterface
from src.models.schemas import (
    DispatchRequestEventSchema,
    DriverStatusEventSchema,
    TaxiTripEventSchema,
    VehicleStatusEventSchema,
    validate_kafka_message,
)
from src.utils.logging import logger


def handle_taxi_trip_created(
    message: TaxiTripEventSchema, db_interface: DBInterface
) -> bool:
    """Handle taxi.trip.created event by writing to TaxiTrip table."""
    try:
        db_interface.bulk_write(
            "TaxiTrip",
            pd.DataFrame(
                [
                    {
                        "trip_id": message.trip_id,
                        "vehicle_id": message.vehicle_id,
                        "driver_id": message.driver_id,
                        "pickup_zone": message.pickup_zone,
                        "dropoff_zone": message.dropoff_zone,
                        "pickup_datetime": message.pickup_datetime,
                        "dropoff_datetime": message.dropoff_datetime,
                        "passenger_count": message.passenger_count,
                        "trip_distance_miles": message.trip_distance_miles,
                        "fare_amount": message.fare_amount,
                        "tip_amount": message.tip_amount,
                    }
                ]
            ),
        )
        logger.info(
            "Taxi trip processed successfully",
            extra={
                "extra_fields": {
                    "event_type": "taxi.trip.created",
                    "trip_id": message.trip_id,
                }
            },
        )
        return True
    except Exception as exc:
        logger.error(f"Error handling taxi.trip.created: {exc}")
        return False


def handle_vehicle_status(
    message: VehicleStatusEventSchema, db_interface: DBInterface
) -> bool:
    """Handle vehicle.status event by writing to VehicleProfile table."""
    try:
        db_interface.bulk_write(
            "VehicleProfile",
            pd.DataFrame(
                [
                    {
                        "vehicle_id": message.vehicle_id,
                        "status": message.status,
                        "current_zone": message.current_zone,
                        "active_since": message.available_at,
                    }
                ]
            ),
        )
        logger.info(
            "Vehicle status processed successfully",
            extra={
                "extra_fields": {
                    "event_type": "vehicle.status",
                    "vehicle_id": message.vehicle_id,
                }
            },
        )
        return True
    except Exception as exc:
        logger.error(f"Error handling vehicle.status: {exc}")
        return False


def handle_driver_status(
    message: DriverStatusEventSchema, db_interface: DBInterface
) -> bool:
    """Handle driver.status event by writing to DriverProfile table."""
    try:
        db_interface.bulk_write(
            "DriverProfile",
            pd.DataFrame(
                [
                    {
                        "driver_id": message.driver_id,
                        "status": message.status,
                        "current_zone": message.current_zone,
                    }
                ]
            ),
        )
        logger.info(
            "Driver status processed successfully",
            extra={
                "extra_fields": {
                    "event_type": "driver.status",
                    "driver_id": message.driver_id,
                }
            },
        )
        return True
    except Exception as exc:
        logger.error(f"Error handling driver.status: {exc}")
        return False


def handle_dispatch_requested(
    message: DispatchRequestEventSchema, db_interface: DBInterface
) -> bool:
    """Handle dispatch.requested event by writing to RideRequest table."""
    try:
        db_interface.bulk_write(
            "RideRequest",
            pd.DataFrame(
                [
                    {
                        "request_id": message.request_id,
                        "request_zone": message.request_zone,
                        "request_time": message.request_time,
                        "expected_passenger_count": message.expected_passenger_count,
                        "urgency_score": message.urgency_score,
                    }
                ]
            ),
        )
        logger.info(
            "Dispatch request processed successfully",
            extra={
                "extra_fields": {
                    "event_type": "dispatch.requested",
                    "request_id": message.request_id,
                }
            },
        )
        return True
    except Exception as exc:
        logger.error(f"Error handling dispatch.requested: {exc}")
        return False


MESSAGE_HANDLERS = {
    "taxi.trip.created": (TaxiTripEventSchema, handle_taxi_trip_created),
    "vehicle.status": (VehicleStatusEventSchema, handle_vehicle_status),
    "driver.status": (DriverStatusEventSchema, handle_driver_status),
    "dispatch.requested": (DispatchRequestEventSchema, handle_dispatch_requested),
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
            "Message validated",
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
