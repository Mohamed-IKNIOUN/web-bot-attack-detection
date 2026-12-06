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

-- 5. Gold: behaviour features per IP (exported by spark/gold_to_postgres.py)
-- Full snapshot of gold_ip_behavior (Hudi, s3a://gold/ip_behavior); one row per IP.
CREATE TABLE IF NOT EXISTS gold_ip_behavior (
    ip VARCHAR(45) PRIMARY KEY,
    total_requests BIGINT NOT NULL,
    unique_urls BIGINT NOT NULL,
    get_requests BIGINT NOT NULL,
    post_requests BIGINT NOT NULL,
    error_requests BIGINT NOT NULL,
    avg_bytes DOUBLE PRECISION,
    requests_per_minute DOUBLE PRECISION NOT NULL,
    unique_user_agents BIGINT NOT NULL,
    computed_at TIMESTAMP NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_gold_ip_behavior_rpm ON gold_ip_behavior (requests_per_minute DESC);
CREATE INDEX IF NOT EXISTS idx_gold_ip_behavior_total ON gold_ip_behavior (total_requests DESC);

-- 6. Gold: suspect IP list (exported by spark/gold_to_postgres.py)
-- Full snapshot of gold_suspect_ips (Hudi, s3a://gold/suspect_ips).
-- reasons = comma-separated rule names (HIGH_REQUEST_RATE, HIGH_ERROR_RATE, SCRAPING, POST_FLOOD, UA_ROTATION).
CREATE TABLE IF NOT EXISTS gold_suspect_ips (
    ip VARCHAR(45) PRIMARY KEY,
    score INTEGER NOT NULL,
    reasons TEXT NOT NULL,
    declared_crawler BOOLEAN NOT NULL DEFAULT FALSE,
    total_requests BIGINT NOT NULL,
    requests_per_minute DOUBLE PRECISION NOT NULL,
    error_rate DOUBLE PRECISION NOT NULL,
    unique_urls BIGINT NOT NULL,
    unique_user_agents BIGINT NOT NULL,
    computed_at TIMESTAMP NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_gold_suspect_ips_score ON gold_suspect_ips (score DESC, total_requests DESC);

-- 7. Gold: most targeted pages (exported by spark/gold_to_postgres.py)
-- Top N pages without query string and without static files; top_rank 1 = most hits.
CREATE TABLE IF NOT EXISTS gold_top_pages (
    top_rank INTEGER PRIMARY KEY,
    url TEXT NOT NULL,
    hits BIGINT NOT NULL,
    unique_ips BIGINT NOT NULL,
    error_hits BIGINT NOT NULL,
    computed_at TIMESTAMP NOT NULL
);

-- 8. Gold: most frequent failing URLs (status >= 400), one row per (url, status)
CREATE TABLE IF NOT EXISTS gold_top_error_urls (
    top_rank INTEGER PRIMARY KEY,
    url TEXT NOT NULL,
    status INTEGER NOT NULL,
    hits BIGINT NOT NULL,
    unique_ips BIGINT NOT NULL,
    computed_at TIMESTAMP NOT NULL
);

-- 9. Gold: KMeans clustering of IP profiles (exported by spark/gold_to_postgres.py)
-- is_anomalous = member of a small cluster OR far from its cluster centre (see spark/ml_kmeans.py).
CREATE TABLE IF NOT EXISTS gold_ip_clusters (
    ip VARCHAR(45) PRIMARY KEY,
    cluster_id INTEGER NOT NULL,
    cluster_size BIGINT NOT NULL,
    cluster_share DOUBLE PRECISION NOT NULL,
    distance_to_center DOUBLE PRECISION NOT NULL,
    is_small_cluster BOOLEAN NOT NULL,
    is_far_from_center BOOLEAN NOT NULL,
    is_anomalous BOOLEAN NOT NULL,
    computed_at TIMESTAMP NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_gold_ip_clusters_anomalous ON gold_ip_clusters (is_anomalous, distance_to_center DESC);