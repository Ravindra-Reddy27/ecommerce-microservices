# Distributed E-Commerce Microservices Architecture

An enterprise-grade, event-driven microservices architecture demonstrating advanced distributed systems patterns. This project serves as a proof-of-concept for handling high-concurrency transactions, network partitions, and eventual consistency in a fault-tolerant manner.

---

## System Highlights & Engineering Patterns

This architecture goes beyond basic CRUD operations, implementing strict distributed systems protections:

### Saga Pattern (Choreographed)
Distributed transactions for order fulfillment spanning Inventory, Payment, and Order services with automated compensating transactions (rollbacks).

### Optimistic Concurrency Control (OCC)
Race-condition prevention using strict versioning (`version = version + 1`) to guarantee inventory is never oversold, even under heavy concurrent load.

### Circuit Breaker Pattern
In-memory state machines (**Closed**, **Open**, **Half-Open**) in the API Gateway to prevent cascading failures when downstream services crash.

### Sliding Window Rate Limiting
Millisecond-accurate Redis-backed rate limiting to defend against API bursts.

### Event Idempotency
Strict consumer deduplication using Redis distributed locks (`SETEX NX`) bound to Kafka `eventId`s to prevent duplicate database writes during partition rebalancing or replays.

### Dead Letter Queues (DLQ) & Quarantine
Poison-pill isolation mapping unparseable Kafka messages into a secure Postgres `dead_letter_messages` table via the Analytics service.

### Serverless Cron Simulation
AWS EventBridge + Lambda simulation (via LocalStack) dropping periodic SQS messages to sweep and release expired inventory reservations.

### Exponential Backoff & Retry
SQS background workers gracefully handling third-party webhook failures up to 5 attempts before sinking to a failure table.

---

##  Architecture Topography

The system comprises **6 decoupled FastAPI services** communicating asynchronously via **Apache Kafka** and **AWS SQS**:

### API Gateway
- Routes external traffic
- Enforces sliding-window rate limits
- Protects internal services via Circuit Breakers

### Order Service
- Entry point for the Saga Orchestrator
- Manages the core state machine:
  ```
  PENDING → RESERVED → COMPLETED / CANCELLED
  ```

### Inventory Service
- Manages physical stock
- Enforces Optimistic Locking
- Listens to SQS for cron-triggered cart expiries

### Payment Service
- Consumes SQS jobs
- Interfaces with simulated external payment gateways
- Injects failures for high-value orders to test rollbacks

### Notification Service
- Idempotent consumer
- Handles transactional:
  - Emails
  - SMS
  - Webhook dispatching
- Uses exponential backoff retries

### Analytics Service
- Event sourcing engine
- Consumes the entire Kafka event stream
- Provides:
  - Immutable audit logs
  - DLQ trapping
  - Hourly metric aggregation

---

## 🚀 Local Setup Instructions

### Prerequisites

- Docker
- Docker Compose

Ensure the following ports are available:

| Service | Port |
|----------|--------|
| API Gateway | 3000 |
| Order Service | 3001 |
| Inventory Service | 3002 |
| Payment Service | 3003 |
| Notification Service | 3004 |
| Analytics Service | 3005 |
| PostgreSQL | 5432 |
| Redis | 6379 |
| Kafka | 9092 |
| LocalStack | 4566 |

Clone the repository to your local machine using Git.

```bash
git clone https://github.com/Ravindra-Reddy27/ecommerce-microservices.git
```

Navigate to the project directory:

```bash
cd ecommerce-microservices
```
Create the `.env` File from the `.env.example` and the change `POSTGRES_USER` and `POSTGRES_PASSWORD` in the respective positions and database_url also.

```bash
cp .env.example .env
```

---

### 1. Boot the Cluster

Clone the repository and start the environment.

```bash
docker-compose up -d --build
```

---

### 2. Verify Infrastructure Health

Wait approximately **30 seconds** for:

- PostgreSQL schemas to initialize
- Kafka partition leaders to be elected

Check system health:

```bash
curl.exe -s http://localhost:3000/api/v1/health
```

**Expected Output**

```json
{
  "status": "UP",
  "gateway_dependencies": {
    "redis": "UP",
    "order-service": "CLOSED",
    "inventory-service": "CLOSED"
  }
}
```

---

### 3. Run the Golden Path Test

## Get Available Products

Retrieve the list of available products from the Product Catalog.

### 1.Endpoint

```http
GET /api/v1/products
```

### Full URL

```text
http://localhost:3000/api/v1/products
```

### Example Request

```bash
curl.exe -X GET "http://localhost:3000/api/v1/products"
```

### Success Response

```json
[
  {
    "productId": "378bef9c-9565-4d28-8a7d-a3192c0574d2",
    "name": "Wireless Headphones",
    "price": 50.00,
    "availableStock": 100
  }
]
```

### 2.Endpoint

```http
POST /api/v1/orders
```

### Full URL

```text
http://localhost:3000/api/v1/orders
```

### Headers

| Header | Value | Required |
|----------|---------|----------|
| Content-Type | application/json | Yes |

### Request Body

> Replace `<PRODUCT_ID>` with a valid product ID obtained from the `GET /api/v1/products` endpoint.

```json
{
  "userId": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "currency": "USD",
  "idempotencyKey": "test-order-005",
  "items": [
    {
      "productId": "<PRODUCT_ID>",
      "quantity": 1,
      "unitPrice": 49.99
    }
  ]
}
```

### Example Request

```bash
curl.exe -X POST "http://localhost:3000/api/v1/orders" `
  -H "Content-Type: application/json" `
  -d "{\"userId\":\"f47ac10b-58cc-4372-a567-0e02b2c3d479\",\"currency\":\"USD\",\"idempotencyKey\":\"test-order-005\",\"items\":[{\"productId\":\"<PRODUCT_ID>\",\"quantity\":1,\"unitPrice\":49.99}]}"
```

### Success Response

```json
{
  "orderId": "e0d93a6c-25e0-4f4d-a814-bf5f6b71bca0",
  "status": "PENDING"
  ...
  ...
}
```




---

## The Dual-Write Mitigation Strategy

A critical challenge in microservices is the **Dual-Write Problem**:

> Atomically updating a local database and publishing an event to a message broker without a distributed transaction.

If the database commits but Kafka crashes before the event is published, the system becomes inconsistent.

This architecture mitigates that risk through multiple layers.

---

## 1. Synchronous Commit + Asynchronous Dispatch

1. Commit the local database transaction.
2. Immediately publish the event to Kafka.

Although a tiny failure window exists between commit and publish, downstream protections reduce the impact.

---

## 2. Idempotent Consumers (Redis Locking)

Since Kafka guarantees **at-least-once delivery**, duplicate events may occur.

### Strategy

Each Kafka event contains:

```text
eventId = UUIDv4
```

Before processing:

```text
processed_event:{service}:{topic}:{eventId}
```

is checked in Redis.

If absent:

1. Process event
2. Create Redis lock using:

```text
SETEX
```

Result:

- No duplicate database writes
- No duplicate notifications
- Safe event replays
- Reliable state reconstruction

---

## 3. Saga Compensating Transactions

If a downstream service fails:

Example:

```text
Inventory Service
      ↓
inventory.reservation_failed
      ↓
Order Service
      ↓
PENDING → CANCELLED
```

This guarantees eventual consistency even when the happy path partially succeeds.

---

## 4. Future Enhancement: Transactional Outbox Pattern

For production-scale deployments:

### Current

```text
Database Commit
        +
Kafka Publish
```

### Future

```text
Database Transaction
    ├── Order Record
    └── Outbox Event

            ↓

Debezium CDC

            ↓

Kafka
```

Benefits:

- Eliminates dual-write vulnerability
- Guarantees event delivery
- Supports exactly-once publishing semantics

---

##  Chaos Testing Commands

## Test the Circuit Breaker

Stop the Order Service:

```bash
docker-compose stop order-service
```

Fire multiple requests:

```bash
for ($i = 1; $i -le 6; $i++) {
    curl.exe -s -X POST http://localhost:3000/api/v1/orders -d "{}"
}
```

Expected:

```text
Circuit Breaker:
CLOSED → OPEN
```

---

## Test Rate Limiting

Fire more than 100 requests within 60 seconds:

```bash
for ($i = 1; $i -le 102; $i++) {
    curl.exe -I -s "http://localhost:3000/api/v1/health" `
        -H "X-User-ID: hacker-99"
}
```

Expected Response:

```http
HTTP/1.1 429 Too Many Requests
Retry-After: <seconds>
```

---

## Cleanup & Teardown

To avoid unnecessary resource consumption on your local machine, stop all running services and remove the associated containers, networks, and volumes when you are finished testing the platform.

## Stop and Remove the Environment

Navigate to the project root directory and execute:

```bash
docker-compose down
```

---

## Key Distributed Systems Concepts Demonstrated

- Event-Driven Architecture
- Microservices Communication
- Apache Kafka Event Streaming
- AWS SQS Queues
- Saga Pattern
- Compensating Transactions
- Optimistic Concurrency Control
- Circuit Breakers
- Sliding Window Rate Limiting
- Event Idempotency
- Dead Letter Queues
- Event Sourcing
- Retry & Backoff Strategies
- Serverless Scheduling
- Distributed Locking
- Eventual Consistency
- Fault Tolerance
- Chaos Engineering
---
