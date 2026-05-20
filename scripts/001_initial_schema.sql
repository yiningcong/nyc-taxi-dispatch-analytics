-- Energy Pipeline - Ingestion Layer Schema
-- This script creates the raw data tables for the ingestion layer

-- Create schemas
CREATE SCHEMA IF NOT EXISTS ingestion;

-- Raw Buildings Table
CREATE TABLE IF NOT EXISTS ingestion.raw_buildings (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    building_id VARCHAR(255) UNIQUE NOT NULL,
    name VARCHAR(255) NOT NULL,
    building_type VARCHAR(100),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    is_deleted BOOLEAN DEFAULT FALSE
);

-- Raw Addresses Table
CREATE TABLE IF NOT EXISTS ingestion.raw_addresses (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    address_id VARCHAR(255) UNIQUE NOT NULL,
    building_id VARCHAR(255) NOT NULL,
    street VARCHAR(255),
    city VARCHAR(100),
    postal_code VARCHAR(20),
    country VARCHAR(100) DEFAULT 'USA',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    is_deleted BOOLEAN DEFAULT FALSE
);

-- Raw Meter Readings Table
CREATE TABLE IF NOT EXISTS ingestion.raw_meter_readings (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    meter_id VARCHAR(255) UNIQUE NOT NULL,
    building_id VARCHAR(255) NOT NULL,
    reading_date TIMESTAMP WITH TIME ZONE NOT NULL,
    consumption_kwh DECIMAL(10, 2) NOT NULL,
    unit VARCHAR(50) DEFAULT 'kWh',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    is_deleted BOOLEAN DEFAULT FALSE
);

-- Indexes for performance
CREATE INDEX IF NOT EXISTS idx_raw_buildings_building_id 
    ON ingestion.raw_buildings(building_id);
CREATE INDEX IF NOT EXISTS idx_raw_buildings_created_at 
    ON ingestion.raw_buildings(created_at);
CREATE INDEX IF NOT EXISTS idx_raw_buildings_is_deleted 
    ON ingestion.raw_buildings(is_deleted);

CREATE INDEX IF NOT EXISTS idx_raw_addresses_building_id 
    ON ingestion.raw_addresses(building_id);
CREATE INDEX IF NOT EXISTS idx_raw_addresses_address_id 
    ON ingestion.raw_addresses(address_id);
CREATE INDEX IF NOT EXISTS idx_raw_addresses_is_deleted 
    ON ingestion.raw_addresses(is_deleted);

CREATE INDEX IF NOT EXISTS idx_raw_meter_readings_building_id 
    ON ingestion.raw_meter_readings(building_id);
CREATE INDEX IF NOT EXISTS idx_raw_meter_readings_reading_date 
    ON ingestion.raw_meter_readings(reading_date);
CREATE INDEX IF NOT EXISTS idx_raw_meter_readings_meter_id 
    ON ingestion.raw_meter_readings(meter_id);
CREATE INDEX IF NOT EXISTS idx_raw_meter_readings_is_deleted 
    ON ingestion.raw_meter_readings(is_deleted);

-- Summary
-- Tables created: raw_buildings, raw_addresses, raw_meter_readings
-- Schema: ingestion
-- Features: UUID primary keys, CONFLICT handling, is_deleted flag for soft deletes
