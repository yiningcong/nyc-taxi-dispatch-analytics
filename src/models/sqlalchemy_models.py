"""SQLAlchemy ORM models for vehicle dispatch analytics tables."""

import uuid

from sqlalchemy import Boolean, Column, DateTime, Integer, Numeric, String, UUID, func
from sqlalchemy.ext.declarative import declarative_base

Base = declarative_base()


class TaxiTrip(Base):
    """ORM model for the taxi_trip table in the ingestion schema."""

    __tablename__ = "taxi_trip"
    __table_args__ = {"schema": "ingestion"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    trip_id = Column(String(255), nullable=False, unique=True)
    vehicle_id = Column(String(255), nullable=False)
    driver_id = Column(String(255), nullable=False)
    pickup_zone = Column(String(100), nullable=False)
    dropoff_zone = Column(String(100), nullable=False)
    pickup_datetime = Column(DateTime(timezone=True), nullable=False)
    dropoff_datetime = Column(DateTime(timezone=True), nullable=True)
    passenger_count = Column(Integer, nullable=False)
    trip_distance_miles = Column(Numeric(10, 2), nullable=False)
    fare_amount = Column(Numeric(10, 2), nullable=False)
    tip_amount = Column(Numeric(10, 2), nullable=False, default=0)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID(as_uuid=True), nullable=False)


class VehicleProfile(Base):
    """ORM model for the vehicle_profile table in the ingestion schema."""

    __tablename__ = "vehicle_profile"
    __table_args__ = {"schema": "ingestion"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    vehicle_id = Column(String(255), nullable=False, unique=True)
    license_plate = Column(String(50), nullable=True)
    vehicle_class = Column(String(50), nullable=True)
    current_zone = Column(String(100), nullable=True)
    status = Column(String(50), nullable=True)
    capacity = Column(Integer, nullable=True)
    active_since = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID(as_uuid=True), nullable=False)


class DriverProfile(Base):
    """ORM model for the driver_profile table in the ingestion schema."""

    __tablename__ = "driver_profile"
    __table_args__ = {"schema": "ingestion"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    driver_id = Column(String(255), nullable=False, unique=True)
    driver_name = Column(String(255), nullable=True)
    home_zone = Column(String(100), nullable=True)
    current_zone = Column(String(100), nullable=True)
    status = Column(String(50), nullable=True)
    rating = Column(Numeric(3, 2), nullable=True)
    total_trips = Column(Integer, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID(as_uuid=True), nullable=False)


class DispatchZone(Base):
    """ORM model for the dispatch_zone table in the dispatch schema."""

    __tablename__ = "dispatch_zone"
    __table_args__ = {"schema": "dispatch"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    zone_id = Column(String(100), nullable=False, unique=True)
    zone_name = Column(String(255), nullable=False)
    city = Column(String(100), nullable=True)
    service_level_target_wait_minutes = Column(Numeric(10, 2), nullable=True)
    active_vehicle_count = Column(Integer, nullable=True)
    demand_band = Column(String(50), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID(as_uuid=True), nullable=False)


class RideRequest(Base):
    """ORM model for the ride_request table in the ingestion schema."""

    __tablename__ = "ride_request"
    __table_args__ = {"schema": "ingestion"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    request_id = Column(String(255), nullable=False, unique=True)
    request_zone = Column(String(100), nullable=False)
    request_time = Column(DateTime(timezone=True), nullable=False)
    expected_passenger_count = Column(Integer, nullable=False)
    urgency_score = Column(Numeric(5, 4), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID(as_uuid=True), nullable=False)


class DispatchDemandForecast(Base):
    """ORM model for the dispatch_demand_forecast table in the dispatch schema."""

    __tablename__ = "dispatch_demand_forecast"
    __table_args__ = {"schema": "dispatch"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    zone_id = Column(String(100), nullable=False)
    forecast_window_start = Column(DateTime(timezone=True), nullable=False)
    forecast_window_end = Column(DateTime(timezone=True), nullable=False)
    predicted_trips = Column(Integer, nullable=False)
    predicted_wait_minutes = Column(Numeric(10, 2), nullable=True)
    predicted_available_vehicles = Column(Integer, nullable=True)
    forecast_model = Column(String(100), nullable=True)
    confidence_score = Column(Numeric(5, 4), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID(as_uuid=True), nullable=False)


class DispatchRecommendation(Base):
    """ORM model for the dispatch_recommendation table in the dispatch schema."""

    __tablename__ = "dispatch_recommendation"
    __table_args__ = {"schema": "dispatch"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    recommendation_id = Column(String(255), nullable=False, unique=True)
    zone_id = Column(String(100), nullable=False)
    recommended_vehicle_id = Column(String(255), nullable=False)
    recommended_driver_id = Column(String(255), nullable=True)
    recommendation_type = Column(String(100), nullable=False)
    priority_score = Column(Numeric(5, 4), nullable=False)
    expected_wait_reduction_minutes = Column(Numeric(10, 2), nullable=True)
    expected_driver_earnings_delta = Column(Numeric(10, 2), nullable=True)
    status = Column(String(50), nullable=True)
    recommendation_window_start = Column(DateTime(timezone=True), nullable=True)
    recommendation_window_end = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID(as_uuid=True), nullable=False)


class DriverShiftAssignment(Base):
    """ORM model for the driver_shift_assignment table in the dispatch schema."""

    __tablename__ = "driver_shift_assignment"
    __table_args__ = {"schema": "dispatch"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    assignment_id = Column(String(255), nullable=False, unique=True)
    driver_id = Column(String(255), nullable=False)
    vehicle_id = Column(String(255), nullable=False)
    zone_id = Column(String(100), nullable=False)
    shift_start = Column(DateTime(timezone=True), nullable=False)
    shift_end = Column(DateTime(timezone=True), nullable=False)
    assignment_status = Column(String(50), nullable=True)
    expected_trip_count = Column(Integer, nullable=True)
    expected_earnings = Column(Numeric(10, 2), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID(as_uuid=True), nullable=False)


class TripSummary(Base):
    """ORM model for the trip_summary table in the dispatch schema."""

    __tablename__ = "trip_summary"
    __table_args__ = {"schema": "dispatch"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    trip_id = Column(String(255), nullable=False, unique=True)
    zone_id = Column(String(100), nullable=False)
    trip_distance_miles = Column(Numeric(10, 2), nullable=False)
    trip_duration_minutes = Column(Numeric(10, 2), nullable=True)
    fare_amount = Column(Numeric(10, 2), nullable=False)
    tip_amount = Column(Numeric(10, 2), nullable=False)
    driver_earnings = Column(Numeric(10, 2), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID(as_uuid=True), nullable=False)


class ZoneHotspot(Base):
    """ORM model for the zone_hotspot table in the dispatch schema."""

    __tablename__ = "zone_hotspot"
    __table_args__ = {"schema": "dispatch"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    hotspot_id = Column(String(255), nullable=False, unique=True)
    zone_id = Column(String(100), nullable=False)
    hour_of_day = Column(Integer, nullable=False)
    day_of_week = Column(Integer, nullable=False)
    demand_index = Column(Numeric(10, 4), nullable=False)
    supply_index = Column(Numeric(10, 4), nullable=True)
    gap_score = Column(Numeric(10, 4), nullable=True)
    generated_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID(as_uuid=True), nullable=False)
