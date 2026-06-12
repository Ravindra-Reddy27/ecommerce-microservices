-- Create Role and Schema
CREATE ROLE order_service_role WITH LOGIN PASSWORD 'order_pass';
CREATE SCHEMA order_service AUTHORIZATION order_service_role;

-- Grant Privileges
GRANT USAGE ON SCHEMA order_service TO order_service_role;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA order_service TO order_service_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA order_service GRANT ALL PRIVILEGES ON TABLES TO order_service_role;

-- Tables
CREATE TABLE order_service.orders (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'PENDING',
    total_amount NUMERIC(12,2) NOT NULL,
    currency CHAR(3) NOT NULL DEFAULT 'USD',
    metadata JSONB DEFAULT '{}',
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    created_at TIMESTAMPTZ DEFAULT now(),
    updated_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE order_service.order_items (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES order_service.orders(id),
    product_id UUID NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(12,2) NOT NULL,
    reserved BOOLEAN NOT NULL DEFAULT false
);

CREATE TABLE order_service.order_status_history (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES order_service.orders(id),
    from_status VARCHAR(50),
    to_status VARCHAR(50) NOT NULL,
    reason TEXT,
    transitioned_at TIMESTAMPTZ DEFAULT now()
);