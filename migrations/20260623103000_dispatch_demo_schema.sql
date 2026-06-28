-- Dispatch demo schema for local Kafka -> Postgres -> API verification.
-- Keeps schema creation in a repo-managed migration file
-- instead of embedding it in Python.
CREATE SCHEMA IF NOT EXISTS ingestion;

CREATE SCHEMA IF NOT EXISTS dispatch;

CREATE TABLE IF NOT EXISTS ingestion.raw_taxi_trips (
    id SERIAL PRIMARY KEY,
    trip_id VARCHAR(50) UNIQUE NOT NULL,
    vehicle_id VARCHAR(50),
    driver_id VARCHAR(50),
    pickup_zone VARCHAR(100),
    dropoff_zone VARCHAR(100),
    pickup_datetime TIMESTAMP WITH TIME ZONE,
    dropoff_datetime TIMESTAMP WITH TIME ZONE,
    passenger_count INT,
    trip_distance_miles DECIMAL(10, 2),
    fare_amount DECIMAL(10, 2),
    tip_amount DECIMAL(10, 2),
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS ingestion.raw_vehicles (
    id SERIAL PRIMARY KEY,
    vehicle_id VARCHAR(50) UNIQUE NOT NULL,
    vehicle_type VARCHAR(50),
    vehicle_class VARCHAR(50),
    license_plate VARCHAR(20),
    model_year INT,
    status VARCHAR(50),
    current_zone VARCHAR(100),
    active_since TIMESTAMP WITH TIME ZONE,
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS ingestion.raw_drivers (
    id SERIAL PRIMARY KEY,
    driver_id VARCHAR(50) UNIQUE NOT NULL,
    driver_name VARCHAR(100),
    license_number VARCHAR(50),
    home_zone VARCHAR(100),
    status VARCHAR(50),
    current_zone VARCHAR(100),
    rating DECIMAL(3, 2),
    total_trips INT,
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS ingestion.raw_dispatch_zones (
    id SERIAL PRIMARY KEY,
    zone_id VARCHAR(50) UNIQUE,
    zone_name VARCHAR(100),
    city VARCHAR(100),
    latitude DECIMAL(10, 8),
    longitude DECIMAL(10, 8),
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS ingestion.ride_requests (
    id SERIAL PRIMARY KEY,
    request_id VARCHAR(50) UNIQUE NOT NULL,
    request_zone VARCHAR(100),
    request_time TIMESTAMP WITH TIME ZONE,
    expected_passenger_count INT,
    urgency_score DECIMAL(10, 4),
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS dispatch.dispatch_demand_forecasts (
    id SERIAL PRIMARY KEY,
    zone_id VARCHAR(50),
    forecast_window_start TIMESTAMP WITH TIME ZONE,
    forecast_window_end TIMESTAMP WITH TIME ZONE,
    predicted_trips INT,
    predicted_wait_minutes DECIMAL(10, 2),
    predicted_available_vehicles INT,
    forecast_model VARCHAR(100),
    confidence_score DECIMAL(5, 4),
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS dispatch.dispatch_recommendations (
    id SERIAL PRIMARY KEY,
    recommendation_id VARCHAR(50) UNIQUE,
    zone_id VARCHAR(50),
    driver_id VARCHAR(50),
    recommended_vehicle_id VARCHAR(50),
    recommended_driver_id VARCHAR(50),
    recommendation_type VARCHAR(100),
    priority_score DECIMAL(5, 4),
    expected_wait_reduction_minutes DECIMAL(10, 2),
    expected_driver_earnings_delta DECIMAL(10, 2),
    status VARCHAR(50),
    recommendation_window_start TIMESTAMP WITH TIME ZONE,
    recommendation_window_end TIMESTAMP WITH TIME ZONE,
    recommendation_text TEXT,
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS dispatch.driver_shift_assignments (
    id SERIAL PRIMARY KEY,
    assignment_id VARCHAR(50) UNIQUE,
    driver_id VARCHAR(50),
    vehicle_id VARCHAR(50),
    zone_id VARCHAR(50),
    shift_start TIMESTAMP WITH TIME ZONE,
    shift_end TIMESTAMP WITH TIME ZONE,
    assignment_status VARCHAR(50),
    expected_trip_count INT,
    expected_earnings DECIMAL(10, 2),
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS dispatch.zone_hotspots (
    id SERIAL PRIMARY KEY,
    hotspot_id VARCHAR(50) UNIQUE,
    zone_id VARCHAR(50),
    hour_of_day INT,
    day_of_week INT,
    demand_index DECIMAL(10, 4),
    supply_index DECIMAL(10, 4),
    gap_score DECIMAL(10, 4),
    demand_level INT,
    detected_at TIMESTAMP WITH TIME ZONE,
    generated_at TIMESTAMP WITH TIME ZONE,
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS dispatch.trip_summaries (
    id SERIAL PRIMARY KEY,
    summary_id VARCHAR(50) UNIQUE,
    trip_id VARCHAR(50),
    zone_id VARCHAR(50),
    trip_distance_miles DECIMAL(10, 2),
    trip_duration_minutes DECIMAL(10, 2),
    fare_amount DECIMAL(10, 2),
    tip_amount DECIMAL(10, 2),
    driver_earnings DECIMAL(10, 2),
    total_revenue DECIMAL(10, 2),
    efficiency_score DECIMAL(5, 2),
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp
);

CREATE INDEX IF NOT EXISTS idx_raw_taxi_trips_trip_id
ON ingestion.raw_taxi_trips (trip_id);

CREATE INDEX IF NOT EXISTS idx_raw_taxi_trips_is_deleted
ON ingestion.raw_taxi_trips (is_deleted);

CREATE INDEX IF NOT EXISTS idx_raw_vehicles_vehicle_id
ON ingestion.raw_vehicles (vehicle_id);

CREATE INDEX IF NOT EXISTS idx_raw_vehicles_is_deleted
ON ingestion.raw_vehicles (is_deleted);

CREATE INDEX IF NOT EXISTS idx_raw_drivers_driver_id
ON ingestion.raw_drivers (driver_id);

CREATE INDEX IF NOT EXISTS idx_raw_drivers_is_deleted
ON ingestion.raw_drivers (is_deleted);

CREATE INDEX IF NOT EXISTS idx_ride_requests_request_id
ON ingestion.ride_requests (request_id);

CREATE INDEX IF NOT EXISTS idx_ride_requests_is_deleted
ON ingestion.ride_requests (is_deleted);
