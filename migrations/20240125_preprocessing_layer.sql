-- Migration for Medallion Architecture - Preprocessing Layer tables
-- Created: 2024-01-25
-- Adds normalized data storage after quality checks

-- Create preprocessing schema
CREATE SCHEMA IF NOT EXISTS preprocessing;

-- Preprocessed buildings table (normalized from ingestion.raw_buildings)
CREATE TABLE IF NOT EXISTS preprocessing.preprocessed_buildings (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    building_id VARCHAR(255) NOT NULL,
    name VARCHAR(255) NOT NULL,
    building_type VARCHAR(50),
    has_data_issues BOOLEAN DEFAULT FALSE,
    issue_count VARCHAR(10) DEFAULT '0',
    preprocessed_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    is_deleted BOOLEAN DEFAULT FALSE,
    tenant_id UUID NOT NULL,
    UNIQUE(building_id, tenant_id)
);

CREATE INDEX idx_preprocessed_buildings_building_id
    ON preprocessing.preprocessed_buildings(building_id);
CREATE INDEX idx_preprocessed_buildings_tenant_id
    ON preprocessing.preprocessed_buildings(tenant_id);
CREATE INDEX idx_preprocessed_buildings_deleted
    ON preprocessing.preprocessed_buildings(is_deleted);

-- Preprocessed meter readings table (normalized from ingestion.raw_meter_readings)
CREATE TABLE IF NOT EXISTS preprocessing.preprocessed_meter_readings (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    meter_id VARCHAR(255) NOT NULL,
    building_id VARCHAR(255) NOT NULL,
    reading_date TIMESTAMP WITH TIME ZONE NOT NULL,
    consumption_kwh NUMERIC(10, 2) NOT NULL,
    has_data_issues BOOLEAN DEFAULT FALSE,
    issue_count VARCHAR(10) DEFAULT '0',
    preprocessed_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    is_deleted BOOLEAN DEFAULT FALSE,
    tenant_id UUID NOT NULL,
    UNIQUE(meter_id, reading_date, tenant_id)
);

CREATE INDEX idx_preprocessed_readings_meter_id
    ON preprocessing.preprocessed_meter_readings(meter_id);
CREATE INDEX idx_preprocessed_readings_building_id
    ON preprocessing.preprocessed_meter_readings(building_id);
CREATE INDEX idx_preprocessed_readings_tenant_id
    ON preprocessing.preprocessed_meter_readings(tenant_id);
CREATE INDEX idx_preprocessed_readings_deleted
    ON preprocessing.preprocessed_meter_readings(is_deleted);
CREATE INDEX idx_preprocessed_readings_date
    ON preprocessing.preprocessed_meter_readings(reading_date);

-- Data Quality DLQ (Dead Letter Queue) - stores validation failures
CREATE TABLE IF NOT EXISTS preprocessing.data_quality_dlq (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    record_id VARCHAR(255) NOT NULL,
    check_type VARCHAR(50) NOT NULL,  -- not_null, unique, range, format, consistency
    column VARCHAR(255) NOT NULL,
    issue_description VARCHAR(500) NOT NULL,
    raw_value VARCHAR(1000),
    severity VARCHAR(20) NOT NULL,  -- error, warning
    flagged_at TIMESTAMP WITH TIME ZONE,
    reviewed BOOLEAN DEFAULT FALSE,
    review_notes VARCHAR(500),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    is_deleted BOOLEAN DEFAULT FALSE
);

CREATE INDEX idx_dlq_record_id ON preprocessing.data_quality_dlq(record_id);
CREATE INDEX idx_dlq_severity ON preprocessing.data_quality_dlq(severity);
CREATE INDEX idx_dlq_reviewed ON preprocessing.data_quality_dlq(reviewed);
CREATE INDEX idx_dlq_flagged_at ON preprocessing.data_quality_dlq(flagged_at);
