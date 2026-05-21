"""Pydantic schema for Kafka event validation."""

from pydantic import BaseModel, Field, field_validator, ConfigDict
from datetime import datetime, timezone
from typing import Optional
from enum import Enum


class BuildingTypeEnum(str, Enum):
    """Building classification types."""

    OFFICE = "office"
    RESIDENTIAL = "residential"
    INDUSTRIAL = "industrial"
    RETAIL = "retail"
    WAREHOUSE = "warehouse"
    OTHER = "other"


class BuildingEventSchema(BaseModel):
    # BaseModel: Pydantic model for data validation, type checking, JSON conversion, etc.
    """Schema for building.created Kafka event."""

    model_config = ConfigDict(str_strip_whitespace=True)

    event_type: str = Field(
        "building.created", description="Event type identifier"
    )  # Automatically validates this is a string with BaseModel's built-in validation
    building_id: str = Field(
        ..., min_length=3, description="Unique building identifier"
    )
    name: str = Field(..., min_length=1, max_length=255, description="Building name")
    building_type: Optional[BuildingTypeEnum] = Field(
        None, description="Building classification"
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Event creation timestamp",
    )

    @field_validator("building_id")
    def validate_building_id(cls, v):
        """Ensure building_id is a alphanumeric with hyphens/underscores."""
        if not all(c.isalnum() or c in "-_" for c in v):
            raise ValueError(
                "building id must be alphanumeric with hyphens/underscores only"
            )
        return v


class AddressEventSchema(BaseModel):
    """Schema for address.created Kafka event."""

    model_config = ConfigDict(str_strip_whitespace=True)

    event_type: str = Field("address.created", description="Event type identifier")
    address_id: str = Field(..., min_length=3, description="Unique address identifier")
    building_id: str = Field(..., min_length=3, description="Reference to building")
    street: str = Field(..., min_length=1, max_length=255, description="Street address")
    city: str = Field(..., min_length=1, max_length=100, description="City name")
    postal_code: str = Field(
        ..., min_length=3, max_length=20, description="Postal code"
    )
    country: str = Field("USA", max_length=100, description="Country name")
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Event creation timestamp",
    )

    @field_validator("postal_code")
    def validate_postal_code(cls, v):
        """Ensure postal_code is not empty"""
        if not v.strip():
            raise ValueError("postal_code cannot be empty")
        return v.upper()


class MeterReadingEventSchema(BaseModel):
    """Schema for meter.reading Kafka event."""

    model_config = ConfigDict(str_strip_whitespace=True)

    event_type: str = Field("meter.reading", description="Event type identifier")
    meter_id: str = Field(..., min_length=3, description="Unique meter identifier")
    building_id: str = Field(..., min_length=3, description="Reference to building")
    reading_date: datetime = Field(..., description="Date/time of meter reading")
    consumption_kwh: float = Field(
        ..., gt=0, le=999999.99, description="Energy consumption in kWh"
    )
    unit: str = Field("kWh", description="Unit of measurement")
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Event creation timestamp",
    )
    # lambda: creates an anonymous, executable function that returns the exact current time in Coordinated Universal Time (UTC) whenever it is called.
    # It acts exactly like writing def get_time(): return ....

    @field_validator("consumption_kwh")
    def validate_consumption(cls, v):
        """Ensure consumption is non-negative."""
        if v < 0:
            raise ValueError("consumption_kwh cannot be negative")
        return round(v, 2)


# Event type to schema mapping
EVENT_SCHEMA_MAP = {
    "building.created": BuildingEventSchema,
    "address.created": AddressEventSchema,
    "meter.reading": MeterReadingEventSchema,
}


def validate_kafka_message(payload: dict, event_type: str) -> BaseModel:
    """Validate Kafka message payload against appropriate schema.

    Args:
        payload: Raw message dictionary from Kafka
        event_type: Type of event to validate against

    Returns:
        Validated Pydantic model instance

    Raises:
        ValueError: If event_type not supported
        ValidationError: If payload doesn't match schema
    """

    if event_type not in EVENT_SCHEMA_MAP:
        raise ValueError(f"Unknown event_type: {event_type}")

    schema_class = EVENT_SCHEMA_MAP[event_type]
    # return payload parsed into the correct Pydantic model
    return schema_class(**payload)
