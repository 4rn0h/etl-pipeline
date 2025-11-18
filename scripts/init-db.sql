-- Create database and user
CREATE USER etl_user WITH PASSWORD 'etl_password';
CREATE DATABASE etl_pipeline;
GRANT ALL PRIVILEGES ON DATABASE etl_pipeline TO etl_user;

-- Connect to etl_pipeline database
\c etl_pipeline;

-- Create tables
CREATE TABLE IF NOT EXISTS processed_events (
    event_id VARCHAR(50) PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    event_timestamp TIMESTAMP NOT NULL,
    amount DECIMAL(15,2),
    currency VARCHAR(10),
    device_type VARCHAR(50),
    location VARCHAR(100),
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    batch_id VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id SERIAL PRIMARY KEY,
    run_date DATE NOT NULL,
    records_processed INTEGER NOT NULL,
    processing_time_seconds DECIMAL(10,2),
    status VARCHAR(20) NOT NULL,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS data_quality_checks (
    id SERIAL PRIMARY KEY,
    check_name VARCHAR(100) NOT NULL,
    check_date DATE NOT NULL,
    records_checked INTEGER NOT NULL,
    records_failed INTEGER NOT NULL,
    check_status VARCHAR(20) NOT NULL,
    details TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for better performance
CREATE INDEX IF NOT EXISTS idx_events_user_id ON processed_events(user_id);
CREATE INDEX IF NOT EXISTS idx_events_timestamp ON processed_events(event_timestamp);
CREATE INDEX IF NOT EXISTS idx_events_batch_id ON processed_events(batch_id);
CREATE INDEX IF NOT EXISTS idx_metrics_run_date ON pipeline_metrics(run_date);

-- Grant permissions to etl_user
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO etl_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO etl_user;