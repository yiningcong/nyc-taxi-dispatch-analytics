from datetime import datetime

from pydantic import BaseModel, field_validator


class TaxiTripMessage(BaseModel):
    """Schema for taxi.trip.created Kafka messages."""

    event_type: str = "taxi.trip.created"
    trip_id: str
    vehicle_id: str
    driver_id: str
    pickup_zone: str
    dropoff_zone: str
    pickup_datetime: datetime
    passenger_count: int
    trip_distance_miles: float
    fare_amount: float

    @field_validator(
        "trip_id", "vehicle_id", "driver_id", "pickup_zone", "dropoff_zone"
    )
    def validate_required_str(cls, value: str) -> str:
        """Validate that required string fields are non-empty and have a minimum length."""
        if not value or len(value.strip()) < 2:
            raise ValueError("Invalid required identifier value")
        return value


class VehicleStatusMessage(BaseModel):
    """Schema for vehicle.status Kafka messages."""

    event_type: str = "vehicle.status"
    vehicle_id: str
    status: str
    current_zone: str
    available_at: datetime


class RideRequestMessage(BaseModel):
    """Schema for dispatch.requested Kafka messages."""

    event_type: str = "dispatch.requested"
    request_id: str
    request_zone: str
    request_time: datetime
    expected_passenger_count: int
    urgency_score: float

    @field_validator("urgency_score")
    def validate_urgency_score(cls, value: float) -> float:
        if value < 0:
            raise ValueError("Urgency score cannot be negative")
        return value


def validate_kafka_message(payload: dict, schema_class):
    """Validate incoming Kafka message against a schema class."""
    try:
        return schema_class(**payload)
    except Exception as exc:
        raise ValueError(f"Invalid message: {exc}") from exc
