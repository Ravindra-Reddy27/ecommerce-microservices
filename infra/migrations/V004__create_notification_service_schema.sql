CREATE ROLE notification_service_role WITH LOGIN PASSWORD 'notification_pass';
CREATE SCHEMA notification_service AUTHORIZATION notification_service_role;

GRANT USAGE ON SCHEMA notification_service TO notification_service_role;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA notification_service TO notification_service_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA notification_service GRANT ALL PRIVILEGES ON TABLES TO notification_service_role;

CREATE TABLE notification_service.notification_logs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    order_id UUID,
    channel VARCHAR(50) NOT NULL,
    template_key VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'QUEUED',
    sent_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ DEFAULT now()
);