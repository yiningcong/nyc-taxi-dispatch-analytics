-- Modify "raw_dispatch_zones" table
ALTER TABLE ingestion.raw_dispatch_zones
ALTER COLUMN is_deleted SET NOT NULL;

-- Modify "raw_drivers" table
ALTER TABLE ingestion.raw_drivers
ALTER COLUMN is_deleted SET NOT NULL;

-- Modify "raw_taxi_trips" table
ALTER TABLE ingestion.raw_taxi_trips
ALTER COLUMN is_deleted SET NOT NULL;

-- Modify "raw_vehicles" table
ALTER TABLE ingestion.raw_vehicles
ALTER COLUMN is_deleted SET NOT NULL;

-- Modify "ride_requests" table
ALTER TABLE ingestion.ride_requests
ALTER COLUMN is_deleted SET NOT NULL;
