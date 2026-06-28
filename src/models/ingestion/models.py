"""Ingestion schema ORM models for Atlas migration management.

These models define the schema for raw Kafka-ingested data in the ingestion schema.
Table names match exactly what the bootstrap migrations create.
The dispatch schema (zone_hotspot, dispatch_demand_forecast, etc.) is fully dbt-managed.

Used by: Atlas (schema diffing and migration generation)
NOT used for: DBInterface (which uses entity_mappings.py for table resolution)
"""


from sqlalchemy import Boolean, Column, DateTime, Index, Integer, Numeric, String
from sqlalchemy.orm import declarative_base
from sqlalchemy.sql import func, text

Base = declarative_base()


class TaxiTrip(Base):
    """Raw taxi trip events from Kafka - ingestion.raw_taxi_trips."""

    __tablename__ = "raw_taxi_trips"
    __table_args__ = (
        Index("idx_raw_taxi_trips_trip_id", "trip_id"),
        Index("idx_raw_taxi_trips_is_deleted", "is_deleted"),
        {"schema": "ingestion"},
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    trip_id = Column(String(50), unique=True, nullable=False)
    vehicle_id = Column(String(50))
    driver_id = Column(String(50))
    pickup_zone = Column(String(100))
    dropoff_zone = Column(String(100))
    pickup_datetime = Column(DateTime(timezone=True))
    dropoff_datetime = Column(DateTime(timezone=True))
    passenger_count = Column(Integer)
    trip_distance_miles = Column(Numeric(10, 2))
    fare_amount = Column(Numeric(10, 2))
    tip_amount = Column(Numeric(10, 2))
    is_deleted = Column(Boolean, server_default=text("FALSE"), nullable=False)
    created_at = Column(
        DateTime(timezone=True), server_default=func.current_timestamp()
    )
    updated_at = Column(
        DateTime(timezone=True), server_default=func.current_timestamp()
    )


class RawVehicle(Base):
    """Raw vehicle status events from Kafka - ingestion.raw_vehicles."""

    __tablename__ = "raw_vehicles"
    __table_args__ = (
        Index("idx_raw_vehicles_vehicle_id", "vehicle_id"),
        Index("idx_raw_vehicles_is_deleted", "is_deleted"),
        {"schema": "ingestion"},
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    vehicle_id = Column(String(50), unique=True, nullable=False)
    vehicle_type = Column(String(50))
    vehicle_class = Column(String(50))
    license_plate = Column(String(20))
    model_year = Column(Integer)
    status = Column(String(50))
    current_zone = Column(String(100))
    active_since = Column(DateTime(timezone=True))
    is_deleted = Column(Boolean, server_default=text("FALSE"), nullable=False)
    created_at = Column(
        DateTime(timezone=True), server_default=func.current_timestamp()
    )
    updated_at = Column(
        DateTime(timezone=True), server_default=func.current_timestamp()
    )


class RawDriver(Base):
    """Raw driver status events from Kafka - ingestion.raw_drivers."""

    __tablename__ = "raw_drivers"
    __table_args__ = (
        Index("idx_raw_drivers_driver_id", "driver_id"),
        Index("idx_raw_drivers_is_deleted", "is_deleted"),
        {"schema": "ingestion"},
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    driver_id = Column(String(50), unique=True, nullable=False)
    driver_name = Column(String(100))
    license_number = Column(String(50))
    home_zone = Column(String(100))
    status = Column(String(50))
    current_zone = Column(String(100))
    rating = Column(Numeric(3, 2))
    total_trips = Column(Integer)
    is_deleted = Column(Boolean, server_default=text("FALSE"), nullable=False)
    created_at = Column(
        DateTime(timezone=True), server_default=func.current_timestamp()
    )
    updated_at = Column(
        DateTime(timezone=True), server_default=func.current_timestamp()
    )


class RawDispatchZone(Base):
    """Raw zone reference data - ingestion.raw_dispatch_zones."""

    __tablename__ = "raw_dispatch_zones"
    __table_args__ = {"schema": "ingestion"}

    id = Column(Integer, primary_key=True, autoincrement=True)
    zone_id = Column(String(50), unique=True)
    zone_name = Column(String(100))
    city = Column(String(100))
    latitude = Column(Numeric(10, 8))
    longitude = Column(Numeric(10, 8))
    is_deleted = Column(Boolean, server_default=text("FALSE"), nullable=False)
    created_at = Column(
        DateTime(timezone=True), server_default=func.current_timestamp()
    )
    updated_at = Column(
        DateTime(timezone=True), server_default=func.current_timestamp()
    )


class RideRequest(Base):
    """Raw ride request events from Kafka - ingestion.ride_requests."""

    __tablename__ = "ride_requests"
    __table_args__ = (
        Index("idx_ride_requests_request_id", "request_id"),
        Index("idx_ride_requests_is_deleted", "is_deleted"),
        {"schema": "ingestion"},
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    request_id = Column(String(50), unique=True, nullable=False)
    request_zone = Column(String(100))
    request_time = Column(DateTime(timezone=True))
    expected_passenger_count = Column(Integer)
    urgency_score = Column(Numeric(10, 4))
    is_deleted = Column(Boolean, server_default=text("FALSE"), nullable=False)
    created_at = Column(
        DateTime(timezone=True), server_default=func.current_timestamp()
    )
    updated_at = Column(
        DateTime(timezone=True), server_default=func.current_timestamp()
    )
