-- NYC Taxi Dispatch Analytics - Ingestion Layer Schema
-- This script creates the raw data tables for the ingestion layer

-- Create schema
CREATE SCHEMA IF NOT EXISTS ingestion;

-- =====================================================
-- Table: raw_taxi_trips
-- =====================================================
CREATE TABLE IF NOT EXISTS ingestion.raw_taxi_trips (
    id SERIAL PRIMARY KEY,
    trip_id VARCHAR(50) UNIQUE NOT NULL,
    vehicle_id VARCHAR(50),
    driver_id VARCHAR(50),
    pickup_zone VARCHAR(100),
    dropoff_zone VARCHAR(100),
    pickup_datetime TIMESTAMP WITH TIME ZONE,
    dropoff_datetime TIMESTAMP WITH TIME ZONE,
    passenger_count INTEGER,
    trip_distance_miles DECIMAL(10, 2),
    fare_amount DECIMAL(10, 2),
    tip_amount DECIMAL(10, 2),
    is_deleted BOOLEAN DEFAULT FALSE NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- =====================================================
-- Table: raw_vehicles
-- =====================================================
CREATE TABLE IF NOT EXISTS ingestion.raw_vehicles (
    id SERIAL PRIMARY KEY,
    vehicle_id VARCHAR(50) UNIQUE NOT NULL,
    vehicle_type VARCHAR(50),
    vehicle_class VARCHAR(50),
    license_plate VARCHAR(20),
    model_year INTEGER,
    status VARCHAR(50),
    current_zone VARCHAR(100),
    active_since TIMESTAMP WITH TIME ZONE,
    is_deleted BOOLEAN DEFAULT FALSE NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- =====================================================
-- Table: raw_drivers
-- =====================================================
CREATE TABLE IF NOT EXISTS ingestion.raw_drivers (
    id SERIAL PRIMARY KEY,
    driver_id VARCHAR(50) UNIQUE NOT NULL,
    driver_name VARCHAR(100),
    license_number VARCHAR(50),
    home_zone VARCHAR(100),
    status VARCHAR(50),
    current_zone VARCHAR(100),
    rating DECIMAL(3, 2),
    total_trips INTEGER,
    is_deleted BOOLEAN DEFAULT FALSE NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- =====================================================
-- Table: raw_dispatch_zones
-- =====================================================
CREATE TABLE IF NOT EXISTS ingestion.raw_dispatch_zones (
    id SERIAL PRIMARY KEY,
    zone_id VARCHAR(50) UNIQUE,
    zone_name VARCHAR(100),
    city VARCHAR(100),
    latitude DECIMAL(10, 8),
    longitude DECIMAL(10, 8),
    is_deleted BOOLEAN DEFAULT FALSE NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- =====================================================
-- Table: ride_requests
-- =====================================================
CREATE TABLE IF NOT EXISTS ingestion.ride_requests (
    id SERIAL PRIMARY KEY,
    request_id VARCHAR(50) UNIQUE NOT NULL,
    request_zone VARCHAR(100),
    request_time TIMESTAMP WITH TIME ZONE,
    expected_passenger_count INTEGER,
    urgency_score DECIMAL(10, 4),
    is_deleted BOOLEAN DEFAULT FALSE NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- =====================================================
-- Indexes for raw_taxi_trips
-- =====================================================
CREATE INDEX IF NOT EXISTS idx_raw_taxi_trips_trip_id
ON ingestion.raw_taxi_trips (trip_id);
CREATE INDEX IF NOT EXISTS idx_raw_taxi_trips_is_deleted
ON ingestion.raw_taxi_trips (is_deleted);

-- =====================================================
-- Indexes for raw_vehicles
-- =====================================================
CREATE INDEX IF NOT EXISTS idx_raw_vehicles_vehicle_id
ON ingestion.raw_vehicles (vehicle_id);
CREATE INDEX IF NOT EXISTS idx_raw_vehicles_is_deleted
ON ingestion.raw_vehicles (is_deleted);

-- =====================================================
-- Indexes for raw_drivers
-- =====================================================
CREATE INDEX IF NOT EXISTS idx_raw_drivers_driver_id
ON ingestion.raw_drivers (driver_id);
CREATE INDEX IF NOT EXISTS idx_raw_drivers_is_deleted
ON ingestion.raw_drivers (is_deleted);

-- =====================================================
-- Indexes for ride_requests
-- =====================================================
CREATE INDEX IF NOT EXISTS idx_ride_requests_request_id
ON ingestion.ride_requests (request_id);
CREATE INDEX IF NOT EXISTS idx_ride_requests_is_deleted
ON ingestion.ride_requests (is_deleted);

-- =====================================================
-- Table Summary
-- =====================================================
-- Tables created:
--   ingestion.raw_taxi_trips      - Raw taxi trip events from Kafka
--   ingestion.raw_vehicles        - Raw vehicle status events from Kafka
--   ingestion.raw_drivers         - Raw driver status events from Kafka
--   ingestion.raw_dispatch_zones  - Raw zone reference data
--   ingestion.ride_requests       - Raw ride request events from Kafka
--
-- Schema: ingestion
-- Features: SERIAL primary keys (auto-increment), unique constraints,
--           is_deleted flag for soft deletes, timestamps with timezone
