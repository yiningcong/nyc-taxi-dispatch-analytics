-- Migration for batch analytics output tables
-- Created: 2024-01-20 (timestamp-based like BMCL migrations)
-- Creates tables for energy audit results, sustainability scores, and consumption anomalies

-- EnergyAuditResults table
CREATE TABLE IF NOT EXISTS energy_audit_results (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    building_id UUID NOT NULL,
    name VARCHAR(255),
    building_type VARCHAR(50),
    avg_consumption DECIMAL(10, 2),
    median_consumption DECIMAL(10, 2),
    efficiency_score INT DEFAULT 50,
    audit_status VARCHAR(20), -- Excellent, Good, Fair, Poor
    recommendations TEXT,
    reading_count INT DEFAULT 0,
    audit_date TIMESTAMP DEFAULT current_timestamp,
    created_at TIMESTAMP DEFAULT current_timestamp,
    updated_at TIMESTAMP DEFAULT current_timestamp,
    is_deleted BOOLEAN DEFAULT FALSE,
    tenant_id UUID NOT NULL,
    CONSTRAINT fk_energy_audit_building FOREIGN KEY (building_id)
    REFERENCES raw_buildings (building_id) ON DELETE CASCADE
);

CREATE INDEX idx_energy_audit_building_id ON energy_audit_results (building_id);
CREATE INDEX idx_energy_audit_tenant_id ON energy_audit_results (tenant_id);
CREATE INDEX idx_energy_audit_deleted ON energy_audit_results (is_deleted);

-- SustainabilityScores table
CREATE TABLE IF NOT EXISTS sustainability_scores (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    building_id UUID NOT NULL,
    name VARCHAR(255),
    sustainability_score INT DEFAULT 50,
    sustainability_level VARCHAR(20), -- Excellent, Good, Fair, Poor
    energy_score INT DEFAULT 50,
    renewable_score INT DEFAULT 50,
    water_score INT DEFAULT 50,
    waste_score INT DEFAULT 50,
    calculation_date TIMESTAMP DEFAULT current_timestamp,
    created_at TIMESTAMP DEFAULT current_timestamp,
    updated_at TIMESTAMP DEFAULT current_timestamp,
    is_deleted BOOLEAN DEFAULT FALSE,
    tenant_id UUID NOT NULL,
    CONSTRAINT fk_sustainability_building FOREIGN KEY (building_id)
    REFERENCES raw_buildings (building_id) ON DELETE CASCADE
);

CREATE INDEX idx_sustainability_building_id ON sustainability_scores (
    building_id
);
CREATE INDEX idx_sustainability_tenant_id ON sustainability_scores (tenant_id);
CREATE INDEX idx_sustainability_deleted ON sustainability_scores (is_deleted);

-- ConsumptionAnomalies table
CREATE TABLE IF NOT EXISTS consumption_anomalies (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    building_id UUID NOT NULL,
    meter_id UUID,
    reading_date DATE NOT NULL,
    consumption_kwh DECIMAL(10, 2) NOT NULL,
    baseline_consumption DECIMAL(10, 2),
    deviation_percent DECIMAL(10, 1),
    anomaly_score INT DEFAULT 0,
    severity VARCHAR(20), -- critical, high, medium, low
    potential_cause TEXT,
    detected_date TIMESTAMP DEFAULT current_timestamp,
    created_at TIMESTAMP DEFAULT current_timestamp,
    updated_at TIMESTAMP DEFAULT current_timestamp,
    is_deleted BOOLEAN DEFAULT FALSE,
    tenant_id UUID NOT NULL,
    CONSTRAINT fk_anomaly_building FOREIGN KEY (building_id)
    REFERENCES raw_buildings (building_id) ON DELETE CASCADE,
    CONSTRAINT fk_anomaly_meter FOREIGN KEY (meter_id)
    REFERENCES raw_meter_readings (meter_id) ON DELETE SET NULL
);

CREATE INDEX idx_anomaly_building_id ON consumption_anomalies (building_id);
CREATE INDEX idx_anomaly_tenant_id ON consumption_anomalies (tenant_id);
CREATE INDEX idx_anomaly_severity ON consumption_anomalies (severity);
CREATE INDEX idx_anomaly_deleted ON consumption_anomalies (is_deleted);
CREATE INDEX idx_anomaly_date ON consumption_anomalies (reading_date);
