"""SQLAlchemy ORM models for ingestion layer tables."""

from sqlalchemy import Column, String, DateTime, UUID, Numeric, Boolean, func
from sqlalchemy.ext.declarative import declarative_base
import uuid

Base = declarative_base()


class RawBuilding(Base):
    """ORM model for raw_buildings table."""

    __tablename__ = "raw_buildings"
    __table_args__ = {"schema": "ingestion"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    building_id = Column(String(255), unique=True, nullable=False)
    name = Column(String(255), nullable=False)
    building_type = Column(String(100), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)

    def __repr__(self) -> str:
        return f"<RawBuilding(id={self.id}, building_id={self.building_id}, name={self.name})>"


class RawAddress(Base):
    """ORM model for raw_addresses table."""

    __tablename__ = "raw_addresses"
    __table_args__ = {"schema": "ingestion"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    address_id = Column(String(255), unique=True, nullable=False)
    building_id = Column(String(255), nullable=False)
    street = Column(String(255), nullable=True)
    city = Column(String(100), nullable=True)
    postal_code = Column(String(20), nullable=True)
    country = Column(String(100), default="USA")
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)

    def __repr__(self) -> str:
        return f"<RawAddress(id={self.id}, address_id={self.address_id}, building_id={self.building_id})>"


class RawMeterReading(Base):
    """ORM model for raw_meter_readings table."""

    __tablename__ = "raw_meter_readings"
    __table_args__ = {"schema": "ingestion"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    meter_id = Column(String(255), unique=True, nullable=False)
    building_id = Column(String(255), nullable=False)
    reading_date = Column(DateTime(timezone=True), nullable=False)
    consumption_kwh = Column(Numeric(10, 2), nullable=False)
    unit = Column(String(50), default="kWh")
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    is_deleted = Column(Boolean, default=False, nullable=False)

    def __repr__(self) -> str:
        return f"<RawMeterReading(id={self.id}, meter_id={self.meter_id}, consumption_kwh={self.consumption_kwh})>"
