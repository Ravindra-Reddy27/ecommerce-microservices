import os
import json
import logging
import asyncio
import uuid
from fastapi import FastAPI, HTTPException, Depends, Response
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy import select
from sqlalchemy import text
import redis.asyncio as redis
from confluent_kafka import Producer, Consumer
from confluent_kafka.admin import AdminClient, NewTopic
from datetime import datetime

from models import Base, Order, OrderItem, OrderStatusHistory
from schemas import OrderCreate, OrderResponse, OrderItemResponse

# Setup Structured JSON Logging
class JsonFormatter(logging.Formatter):
    def format(self, record):
        log_record = {
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "service": "order-service",
            "message": record.getMessage()
        }
        if record.exc_info:
            log_record["error"] = self.formatException(record.exc_info)
        return json.dumps(log_record)

logger = logging.getLogger("order-service")
handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger.addHandler(handler)
logger.setLevel(logging.INFO)

app = FastAPI()

# Database Setup
DATABASE_URL = os.getenv("DATABASE_URL")
engine = create_async_engine(DATABASE_URL, echo=False)
async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

async def get_db():
    async with async_session() as session:
        yield session

# Redis Setup
redis_client = redis.Redis(host=os.getenv("REDIS_HOST", "redis"), port=int(os.getenv("REDIS_PORT", 6379)), decode_responses=True)

# Kafka Setup
kafka_producer = Producer({'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092")})

# --- Saga Orchestrator Consumer ---
async def consume_saga_events():
    """Listens to other services to update the master order status."""
    conf = {
        'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092"),
        'group.id': 'order-service-saga-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }
    consumer = Consumer(conf)
    consumer.subscribe([
        'inventory.reserved', 'inventory.reservation_failed',
        'payment.succeeded', 'payment.failed', 'order.cancelled'
    ])

    logger.info("Order Saga Orchestrator started listening for events...")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            await asyncio.sleep(0.1)
            continue
        if msg.error():
            continue

        try:
            payload = json.loads(msg.value().decode('utf-8'))
            order_id = payload.get('orderId')
            topic = msg.topic()

            if not order_id:
                consumer.commit(msg)
                continue

            async with async_session() as db:
                order_res = await db.execute(select(Order).where(Order.id == order_id))
                order = order_res.scalar_one_or_none()
                
                if not order:
                    logger.warning(f"Received {topic} for unknown order {order_id}")
                    consumer.commit(msg)
                    continue

                old_status = order.status
                new_status = old_status

                # Determine state transition
                if topic == 'inventory.reserved':
                    new_status = 'RESERVED'
                    # Publish order.confirmed to trigger Payment Service
                    confirm_event = {
                        "eventId": str(uuid.uuid4()),
                        "eventType": "ORDER_CONFIRMED",
                        "orderId": str(order_id),
                        "userId": str(order.user_id),
                        "totalAmount": float(order.total_amount),
                        "currency": order.currency,
                        "idempotencyKey": order.idempotency_key
                    }
                    kafka_producer.produce('order.confirmed', value=json.dumps(confirm_event).encode('utf-8'))
                    kafka_producer.flush()

                elif topic == 'inventory.reservation_failed':
                    new_status = 'CANCELLED'
                elif topic == 'payment.succeeded':
                    new_status = 'COMPLETED'
                elif topic in ['payment.failed', 'order.cancelled']:
                    new_status = 'CANCELLED'

                # Apply transition
                if new_status != old_status:
                    order.status = new_status
                    db.add(OrderStatusHistory(
                        order_id=order.id, 
                        from_status=old_status, 
                        to_status=new_status, 
                        reason=f"Transitioned by {topic}"
                    ))
                    await db.commit()
                    logger.info(f"Saga: Order {order_id} transitioned from {old_status} to {new_status}")

            consumer.commit(msg)
        except Exception as e:
            logger.error(f"Saga processing error: {e}")
            await asyncio.sleep(1)


@app.post("/internal/orders", response_model=OrderResponse, status_code=201)
async def create_order(order_req: OrderCreate, db: AsyncSession = Depends(get_db)):
    idemp_key = f"idempotency:{order_req.idempotencyKey}"
    
    cached_response = await redis_client.get(idemp_key)
    if cached_response:
        return Response(content=cached_response, media_type="application/json", status_code=200)

    total_amount = sum(item.quantity * item.unitPrice for item in order_req.items)

    try:
        new_order = Order(
            user_id=order_req.userId,
            total_amount=total_amount,
            currency=order_req.currency,
            idempotency_key=order_req.idempotencyKey
        )
        db.add(new_order)
        await db.flush()

        order_items = []
        for item in order_req.items:
            db_item = OrderItem(order_id=new_order.id, product_id=item.productId, quantity=item.quantity, unit_price=item.unitPrice)
            db.add(db_item)
            order_items.append(db_item)

        db.add(OrderStatusHistory(order_id=new_order.id, from_status=None, to_status='PENDING'))
        await db.commit()
        await db.refresh(new_order)

    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail="Failed to create order")

    event_payload = {
        "eventId": str(new_order.id), 
        "eventType": "ORDER_CREATED",
        "occurredAt": datetime.utcnow().isoformat(),
        "orderId": str(new_order.id),
        "userId": str(new_order.user_id),
        "items": [{"productId": str(i.product_id), "quantity": i.quantity, "unitPrice": float(i.unit_price)} for i in order_items],
        "totalAmount": float(new_order.total_amount),
        "currency": new_order.currency,
        "idempotencyKey": new_order.idempotency_key,
        "schemaVersion": "1.0"
    }
    
    try:
        kafka_producer.produce("order.created", value=json.dumps(event_payload).encode('utf-8'))
        kafka_producer.flush()
    except Exception as e:
        logger.error(f"Failed to publish to Kafka: {str(e)}")

    response_data = OrderResponse(
        id=new_order.id, userId=new_order.user_id, status=new_order.status,
        totalAmount=float(new_order.total_amount), currency=new_order.currency,
        idempotencyKey=new_order.idempotency_key, createdAt=new_order.created_at,
        items=[OrderItemResponse(productId=i.product_id, quantity=i.quantity, unitPrice=float(i.unit_price)) for i in order_items]
    )
    
    await redis_client.setex(idemp_key, 86400, response_data.model_dump_json())
    return response_data

@app.on_event("startup")
async def startup_event():
    # Start the orchestrator task
    asyncio.create_task(consume_saga_events())

@app.get("/health", status_code=200)
async def health_check(db: AsyncSession = Depends(get_db)):
    health_status = {
        "status": "UP",
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "dependencies": {
            "postgres": "DOWN",
            "redis": "DOWN",
            "kafka": "DOWN"
        }
    }
    
    # 1. Probe PostgreSQL Connectivity
    try:
        await db.execute(text("SELECT 1"))
        health_status["dependencies"]["postgres"] = "UP"
    except Exception as e:
        logger.error(f"Health check failed for Postgres: {e}")
        health_status["status"] = "DEGRADED"

    # 2. Probe Redis Connectivity
    try:
        redis_ping = await redis_client.ping()
        if redis_ping:
            health_status["dependencies"]["redis"] = "UP"
    except Exception as e:
        logger.error(f"Health check failed for Redis: {e}")
        health_status["status"] = "DEGRADED"

    # 3. Probe Kafka Broker Connectivity
    try:
        # Request metadata from cluster to actively verify broker connection status
        cluster_metadata = kafka_producer.list_topics(timeout=2.0)
        if cluster_metadata:
            health_status["dependencies"]["kafka"] = "UP"
    except Exception as e:
        logger.error(f"Health check failed for Kafka: {e}")
        health_status["status"] = "DEGRADED"

    # If all dependencies are completely unreachable, mark the whole service as DOWN
    all_deps = health_status["dependencies"].values()
    if all("DOWN" == status for status in all_deps):
        health_status["status"] = "DOWN"
        return Response(content=json.dumps(health_status), media_type="application/json", status_code=503)

    return health_status