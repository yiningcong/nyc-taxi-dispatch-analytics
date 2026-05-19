from pydantic import BaseModel, field_validator, Field
from typing import Optional
from datetime import datetime

class BuildingMessage(BaseModel):
    event_type: str = "building.created"
    building_id: str
    name: str
    building_type: Optional[str] = None
    created_at: datetime
    
    @field_validator('building_id')
    def validate_building_id(cls, v):
        if not v or len(v) < 3:
            raise ValueError("Invalid building_id")
        return v
    
class AddressMessage(BaseModel):
    event_type: str = "meter.reading"
    meter_id: str
    building_id: str
    street: str
    city: str
    postal_code: str
    
class MeterReadingMessage(BaseModel):
    event_type: str = "meter.reading"
    meter_id: str
    building_id: str
    reading_date: datetime
    consumption_kwh: float
    
    @field_validator('consumption_kwh')
    def validate_consumption(cls, v):
        if v < 0:
            raise ValueError("Consumption cannot be negative")
        return v    

def validate_kafka_message(payload: dict, schema_class):
    """Validate incoming Kafka message"""
    try:
        return schema_class(**payload)
    except Exception as e:
        raise ValueError(f"Invalid message: {e}")
