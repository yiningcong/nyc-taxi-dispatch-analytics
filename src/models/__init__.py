"""Data models module for vehicle dispatch analytics."""

from src.models.schemas import (
    DispatchRequestEventSchema,
    DriverStatusEventSchema,
    TaxiTripEventSchema,
    VehicleStatusEventSchema,
    validate_kafka_message,
)

__all__ = [
    "TaxiTripEventSchema",
    "VehicleStatusEventSchema",
    "DriverStatusEventSchema",
    "DispatchRequestEventSchema",
    "validate_kafka_message",
]
