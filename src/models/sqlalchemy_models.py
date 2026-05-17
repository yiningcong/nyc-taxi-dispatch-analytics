from sqlalchemy import Column, String, DateTime, UUID, Float, Integer, Boolean
from sqlalchemy.ext.declarative import declarative_base
from datetime import datetime
import uuid

Base = declarative_base()
class RawBuilding(Base):
    __tablename__ = "raw_buildings"
    __tableargs__ = {"schema": "ingestion"}
    
    id = Column(UUID, primary_key=True, default=uuid.uuid4)
    building_id = Column(String, unique=True, nullable=False)
    name = Column(String, nullable=False)
    building_type = Column(String)
    created_at = Column(DateTime, default=datetime.timezone.utc)
    updated_at = Column(DateTime, default=datetime.timezone.utc, onupdate=datetime.timezone.utc)
    is_deleted = Column(Boolean, default=False)

class RawAddress(Base):
    __tablename__ = "raw_addresses"
    __table_args__ = {"schema": "ingestion"}
    
    id = Column(UUID, primary_key=True, default=uuid.uuid4)
    address_id = Column(String, unique=True, nullable=False)
    building_id = Column(String, nullable=False)
    street = Column(String)
    city = Column(String)
    postal_code = Column(String)
    created_at = Column(DateTime, default=datetime.timezone.utc)

class RawMeterReading(Base):
    __tablename__ = "raw_meter_readings"
    __table_args__ = {"schema": "ingestion"}
    
    id = Column(UUID, primary_key=True, default=uuid.uuid4)
    meter_id = Column(String, unique=True, nullable=False)
    building_id = Column(String, nullable=False)
    reading_date = Column(DateTime, nullable=False)
    consumption_kwh = Column(Float, nullable=False)
    created_at = Column(DateTime, default=datetime.timezone.utc)
    