-- ==============================================================================
-- Web Bot & Attack Detection (IL-09) — PostgreSQL Initialization Script
-- Executed automatically by postgres:15-alpine on first container startup.
-- ==============================================================================

-- Create dedicated metadata database for Apache Airflow
SELECT 'CREATE DATABASE airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec

-- Connect to the primary security analytics database
\connect security_db;

-- 1. IP Behavior Profiles (Gold MLlib Clustering / Scoring output)
CREATE TABLE IF NOT EXISTS ip_profiles (
    id SERIAL PRIMARY KEY,
    ip_address VARCHAR(45) NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    request_count INTEGER NOT NULL DEFAULT 0,
    error_rate DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    unique_endpoints INTEGER NOT NULL DEFAULT 0,
    avg_payload_bytes DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    bot_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    cluster_label VARCHAR(64) NOT NULL DEFAULT 'normal',
    is_malicious BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_ip_window UNIQUE (ip_address, window_start, window_end)
);

CREATE INDEX IF NOT EXISTS idx_ip_profiles_ip ON ip_profiles (ip_address);
CREATE INDEX IF NOT EXISTS idx_ip_profiles_malicious ON ip_profiles (is_malicious);
CREATE INDEX IF NOT EXISTS idx_ip_profiles_window ON ip_profiles (window_end DESC);

-- 2. Security Alerts (High-risk detections for Grafana alerting & triage)
CREATE TABLE IF NOT EXISTS security_alerts (
    id SERIAL PRIMARY KEY,
    alert_id VARCHAR(64) UNIQUE NOT NULL,
    detected_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    source_ip VARCHAR(45) NOT NULL,
    attack_type VARCHAR(64) NOT NULL,
    severity VARCHAR(16) NOT NULL CHECK (severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
    confidence DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    target_endpoint VARCHAR(255),
    details JSONB DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_security_alerts_detected ON security_alerts (detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_security_alerts_severity ON security_alerts (severity);
CREATE INDEX IF NOT EXISTS idx_security_alerts_type ON security_alerts (attack_type);

-- 3. Pipeline Execution & Performance Metrics
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id SERIAL PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL,
    stage VARCHAR(32) NOT NULL CHECK (stage IN ('bronze', 'silver', 'gold', 'e2e')),
    records_processed BIGINT NOT NULL DEFAULT 0,
    duration_ms DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    status VARCHAR(16) NOT NULL DEFAULT 'SUCCESS',
    recorded_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_stage ON pipeline_metrics (stage, recorded_at DESC);

-- 4. MLlib Model Evaluation Metrics
CREATE TABLE IF NOT EXISTS ml_model_metrics (
    id SERIAL PRIMARY KEY,
    model_name VARCHAR(64) NOT NULL,
    model_version VARCHAR(32) NOT NULL,
    silhouette_score DOUBLE PRECISION,
    f1_score DOUBLE PRECISION,
    precision_score DOUBLE PRECISION,
    recall_score DOUBLE PRECISION,
    trained_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
