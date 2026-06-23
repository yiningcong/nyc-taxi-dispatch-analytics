"""Pydantic schema for vehicle dispatch event validation."""

from datetime import datetime, timezone
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator


class TaxiTripEventSchema(BaseModel):
    """Schema for taxi.trip.created Kafka event."""

    model_config = ConfigDict(str_strip_whitespace=True)

    event_type: str = Field("taxi.trip.created", description="Event type identifier")
    trip_id: str = Field(..., min_length=3, description="Unique trip identifier")
    vehicle_id: str = Field(..., min_length=3, description="Vehicle assigned to trip")
    driver_id: str = Field(..., min_length=3, description="Driver assigned to trip")
    pickup_zone: str = Field(..., min_length=1, description="Pickup zone identifier")
    dropoff_zone: str = Field(..., min_length=1, description="Dropoff zone identifier")
    pickup_datetime: datetime = Field(..., description="Pickup timestamp")
    dropoff_datetime: Optional[datetime] = Field(None, description="Dropoff timestamp")
    passenger_count: int = Field(..., ge=1, le=8, description="Passenger count")
    trip_distance_miles: float = Field(..., ge=0, description="Trip distance in miles")
    fare_amount: float = Field(..., ge=0, description="Fare amount")
    tip_amount: float = Field(0.0, ge=0, description="Tip amount")
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Event creation timestamp",
    )

    @field_validator("trip_distance_miles", "fare_amount", "tip_amount")
    def validate_money_and_distance(cls, v):
        if v < 0:
            raise ValueError("Numeric trip fields cannot be negative")
        return round(v, 2)


class VehicleStatusEventSchema(BaseModel):
    """Schema for vehicle.status Kafka event."""

    model_config = ConfigDict(str_strip_whitespace=True)

    event_type: str = Field("vehicle.status", description="Event type identifier")
    vehicle_id: str = Field(..., min_length=3, description="Unique vehicle identifier")
    status: str = Field(..., min_length=1, description="Vehicle status")
    current_zone: str = Field(..., min_length=1, description="Current zone identifier")
    available_at: Optional[datetime] = Field(None, description="Availability timestamp")
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Event creation timestamp",
    )


class DriverStatusEventSchema(BaseModel):
    """Schema for driver.status Kafka event."""

    model_config = ConfigDict(str_strip_whitespace=True)

    event_type: str = Field("driver.status", description="Event type identifier")
    driver_id: str = Field(..., min_length=3, description="Unique driver identifier")
    status: str = Field(..., min_length=1, description="Driver status")
    current_zone: str = Field(..., min_length=1, description="Current zone identifier")
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Event creation timestamp",
    )


class DispatchRequestEventSchema(BaseModel):
    """Schema for dispatch.requested Kafka event."""

    model_config = ConfigDict(str_strip_whitespace=True)

    event_type: str = Field("dispatch.requested", description="Event type identifier")
    request_id: str = Field(
        ..., min_length=3, description="Unique dispatch request identifier"
    )
    request_zone: str = Field(..., min_length=1, description="Zone needing coverage")
    request_time: datetime = Field(..., description="Request timestamp")
    expected_passenger_count: int = Field(
        ..., ge=1, le=8, description="Expected riders"
    )
    urgency_score: float = Field(..., ge=0, le=1, description="Dispatch urgency score")
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Event creation timestamp",
    )


# Event type to schema mapping
EVENT_SCHEMA_MAP = {
    "taxi.trip.created": TaxiTripEventSchema,
    "vehicle.status": VehicleStatusEventSchema,
    "driver.status": DriverStatusEventSchema,
    "dispatch.requested": DispatchRequestEventSchema,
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
