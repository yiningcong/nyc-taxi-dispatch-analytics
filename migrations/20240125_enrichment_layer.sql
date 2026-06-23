-- Migration for Medallion Architecture - Enrichment Layer tables
-- Created: 2024-01-25
-- Adds feature engineering outputs from business logic

-- Create enrichment schema
CREATE SCHEMA IF NOT EXISTS enrichment;

-- Stage 1: Energy Efficiency Features (base features)
-- Dependencies: PreprocessedBuildings, PreprocessedMeterReadings
-- Used by: Stage 2 pipelines (efficiency scoring, anomaly detection, sustainability)
CREATE TABLE IF NOT EXISTS enrichment.energy_efficiency_features (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    building_id VARCHAR(255) NOT NULL,
    avg_consumption NUMERIC(10, 2),
    median_consumption NUMERIC(10, 2),
    consumption_std NUMERIC(10, 2),
    baseline_consumption NUMERIC(10, 2),
    efficiency_ratio NUMERIC(10, 4),  -- actual / baseline
    reading_count VARCHAR(10),
    feature_stage VARCHAR(10) DEFAULT '1',
    calculated_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    is_deleted BOOLEAN DEFAULT FALSE,
    tenant_id UUID NOT NULL,
    UNIQUE (building_id, tenant_id)
);

CREATE INDEX idx_energy_features_building_id
ON enrichment.energy_efficiency_features (building_id);
CREATE INDEX idx_energy_features_tenant_id
ON enrichment.energy_efficiency_features (tenant_id);
CREATE INDEX idx_energy_features_stage
ON enrichment.energy_efficiency_features (feature_stage);
CREATE INDEX idx_energy_features_deleted
ON enrichment.energy_efficiency_features (is_deleted);

-- Stage 2a: Energy Audit Results (efficiency scores and recommendations)
-- Dependencies: Stage 1 (EnergyEfficiencyFeatures)
-- Consumes: EnergyEfficiencyFeatures, PreprocessedBuildings
CREATE TABLE IF NOT EXISTS enrichment.energy_audit_results (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    building_id VARCHAR(255) NOT NULL,
    efficiency_score VARCHAR(3) DEFAULT '50',  -- 0-100
    audit_status VARCHAR(20),  -- Excellent, Good, Fair, Poor
    recommendations VARCHAR(1000),
    feature_stage VARCHAR(10) DEFAULT '2',
    calculated_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    is_deleted BOOLEAN DEFAULT FALSE,
    tenant_id UUID NOT NULL,
    UNIQUE (building_id, tenant_id)
);

CREATE INDEX idx_audit_results_building_id
ON enrichment.energy_audit_results (building_id);
CREATE INDEX idx_audit_results_tenant_id
ON enrichment.energy_audit_results (tenant_id);
CREATE INDEX idx_audit_results_status
ON enrichment.energy_audit_results (audit_status);
CREATE INDEX idx_audit_results_score
ON enrichment.energy_audit_results (efficiency_score);

-- Stage 2b: Consumption Anomalies (statistical outliers)
-- Dependencies: Stage 1 (EnergyEfficiencyFeatures)
-- Consumes: EnergyEfficiencyFeatures (baseline), PreprocessedMeterReadings
CREATE TABLE IF NOT EXISTS enrichment.consumption_anomalies (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    building_id VARCHAR(255) NOT NULL,
    meter_id VARCHAR(255),
    reading_date DATE NOT NULL,
    consumption_kwh NUMERIC(10, 2),
    baseline_consumption NUMERIC(10, 2),
    deviation_percent NUMERIC(10, 1),
    anomaly_score VARCHAR(3) DEFAULT '0',  -- 0-100
    severity VARCHAR(20),  -- critical, high, medium, low
    potential_cause VARCHAR(500),
    feature_stage VARCHAR(10) DEFAULT '2',
    calculated_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT current_timestamp,
    is_deleted BOOLEAN DEFAULT FALSE,
    tenant_id UUID NOT NULL
);

CREATE INDEX idx_anomalies_building_id
ON enrichment.consumption_anomalies (building_id);
CREATE INDEX idx_anomalies_tenant_id
ON enrichment.consumption_anomalies (tenant_id);
CREATE INDEX idx_anomalies_severity
ON enrichment.consumption_anomalies (severity);
CREATE INDEX idx_anomalies_score
ON enrichment.consumption_anomalies (anomaly_score);
CREATE INDEX idx_anomalies_reading_date
ON enrichment.consumption_anomalies (reading_date);

-- Optional: Stage 2c features can be added here in future (sustainability metrics, etc)
-- COMMENT: 'Stage 2c ready for expansion'
