CREATE ROLE payment_service_role WITH LOGIN PASSWORD 'payment_pass';
CREATE SCHEMA payment_service AUTHORIZATION payment_service_role;

GRANT USAGE ON SCHEMA payment_service TO payment_service_role;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA payment_service TO payment_service_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA payment_service GRANT ALL PRIVILEGES ON TABLES TO payment_service_role;

CREATE TABLE payment_service.payment_transactions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL,
    amount NUMERIC(12,2) NOT NULL,
    currency CHAR(3) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'INITIATED',
    provider_reference VARCHAR(255),
    failure_reason TEXT,
    retry_count INTEGER NOT NULL DEFAULT 0,
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    created_at TIMESTAMPTZ DEFAULT now(),
    updated_at TIMESTAMPTZ DEFAULT now()
);