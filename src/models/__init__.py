"""Data models module."""

from src.models.schemas import (
    BuildingEventSchema,
    AddressEventSchema,
    MeterReadingEventSchema,
    validate_kafka_message,
)

__all__ = [
    "BuildingEventSchema",
    "AddressEventSchema",
    "MeterReadingEventSchema",
    "validate_kafka_message",
]
