CREATE ROLE analytics_service_role WITH LOGIN PASSWORD 'analytics_pass';
CREATE SCHEMA analytics_service AUTHORIZATION analytics_service_role;

GRANT USAGE ON SCHEMA analytics_service TO analytics_service_role;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA analytics_service TO analytics_service_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics_service GRANT ALL PRIVILEGES ON TABLES TO analytics_service_role;

CREATE TABLE analytics_service.order_events_log (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_type VARCHAR(100) NOT NULL,
    order_id UUID,
    user_id UUID,
    payload JSONB NOT NULL,
    kafka_offset BIGINT,
    kafka_partition INTEGER,
    kafka_topic VARCHAR(255),
    processed_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE analytics_service.hourly_order_metrics (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    hour_bucket TIMESTAMPTZ NOT NULL UNIQUE,
    total_orders INTEGER NOT NULL DEFAULT 0,
    total_revenue NUMERIC(14,2) NOT NULL DEFAULT 0,
    successful_orders INTEGER NOT NULL DEFAULT 0,
    failed_orders INTEGER NOT NULL DEFAULT 0,
    avg_order_value NUMERIC(12,2),
    computed_at TIMESTAMPTZ DEFAULT now()
);

-- DLQ Table (Mandated in Phase 3.1)
CREATE TABLE analytics_service.dead_letter_messages (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    original_topic VARCHAR(255) NOT NULL,
    original_partition INTEGER NOT NULL,
    original_offset VARCHAR(255) NOT NULL,
    failed_at TIMESTAMPTZ NOT NULL,
    error_message TEXT NOT NULL,
    retry_count INTEGER NOT NULL,
    payload JSONB NOT NULL,
    resolved BOOLEAN DEFAULT false,
    created_at TIMESTAMPTZ DEFAULT now()
);