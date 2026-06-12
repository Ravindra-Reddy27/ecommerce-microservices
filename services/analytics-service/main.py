import os
import json
import logging
import asyncio
import uuid
from datetime import datetime, timedelta
from fastapi import FastAPI, Depends, Query
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy import text
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic

# Import all models including the Hourly metric
from models import Base, OrderEventLog, DeadLetterMessage, HourlyOrderMetric

# Structured Logging
class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "service": "analytics-service",
            "message": record.getMessage()
        })

logger = logging.getLogger("analytics-service")
handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger.addHandler(handler)
logger.setLevel(logging.INFO)

app = FastAPI()

# Database Setup
engine = create_async_engine(os.getenv("DATABASE_URL"), echo=False)
async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

async def consume_all_events():
    """Event Sourcing: Swallows every event in the system and logs it immutably."""
    conf = {
        'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092"),
        'group.id': 'analytics-service-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }
    consumer = Consumer(conf)
    
    # Listen to the entire firehose
    consumer.subscribe([
        'order.created', 'order.confirmed', 'order.cancelled',
        'inventory.reserved', 'inventory.reservation_failed',
        'payment.initiated', 'payment.succeeded', 'payment.failed',
        'dead.letter.queue'
    ])

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            await asyncio.sleep(0.1)
            continue
        if msg.error():
            logger.error(f"Consumer error: {msg.error()}")
            continue

        try:
            topic = msg.topic()
            raw_value = msg.value().decode('utf-8')
            
            try:
                payload = json.loads(raw_value)
            except json.JSONDecodeError:
                # If the wrapper itself is broken, salvage what we can
                payload = {"payload": raw_value, "error_message": "Fatal JSON Decode Error"}

            async with async_session() as db:
                if topic == 'dead.letter.queue':
                    # --- REQUIREMENT #14: Bulletproof DLQ Handling ---
                    raw_payload = payload.get('payload', '{}')
                    
                    if isinstance(raw_payload, dict):
                        parsed_payload = raw_payload
                    elif isinstance(raw_payload, str):
                        try:
                            parsed_payload = json.loads(raw_payload)
                        except json.JSONDecodeError:
                            parsed_payload = {"raw_text": raw_payload}
                    else:
                        parsed_payload = {"raw_data": str(raw_payload)}

                    dlq_entry = DeadLetterMessage(
                        id=uuid.uuid4(),
                        original_topic=payload.get('original_topic', 'unknown'),
                        original_partition=payload.get('original_partition', 0),
                        original_offset=str(payload.get('original_offset', '0')),
                        failed_at=datetime.utcnow(), 
                        error_message=payload.get('error_message', 'Unknown error'),
                        retry_count=payload.get('retry_count', 3),
                        payload=parsed_payload 
                    )
                    db.add(dlq_entry)
                    logger.warning(f"Intercepted Poison Pill from {payload.get('original_topic')}. Quarantined in DB.")
                
                else:
                    # Normal Event Sourcing Logging
                    event_type = payload.get('eventType', topic)
                    log_entry = OrderEventLog(
                        id=uuid.uuid4(),
                        event_type=event_type,
                        order_id=payload.get('orderId'),
                        user_id=payload.get('userId'),
                        kafka_topic=topic,
                        kafka_partition=msg.partition(),
                        kafka_offset=msg.offset(),
                        processed_at=datetime.utcnow(),
                        payload=payload
                    )
                    db.add(log_entry)
                    logger.info(f"Audited event {topic}")
                
                await db.commit()
            
            consumer.commit(msg)
        except Exception as e:
            logger.error(f"Failed to audit event: {e}")
            # Commit to avoid poisonous infinite loop blocking the partition
            consumer.commit(msg) 

@app.on_event("startup")
async def startup_event():
    # Programmatically create all topics with 6 partitions to prevent UNKNOWN_TOPIC_OR_PART errors
    admin_client = AdminClient({'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092")})
    topics_to_create = [
        NewTopic("order.created", num_partitions=6, replication_factor=1),
        NewTopic("order.confirmed", num_partitions=6, replication_factor=1),
        NewTopic("order.cancelled", num_partitions=6, replication_factor=1),
        NewTopic("inventory.reserved", num_partitions=6, replication_factor=1),
        NewTopic("inventory.reservation_failed", num_partitions=6, replication_factor=1),
        NewTopic("payment.initiated", num_partitions=6, replication_factor=1),
        NewTopic("payment.succeeded", num_partitions=6, replication_factor=1),
        NewTopic("payment.failed", num_partitions=6, replication_factor=1),
        NewTopic("dead.letter.queue", num_partitions=6, replication_factor=1)
    ]
    fs = admin_client.create_topics(topics_to_create)
    for topic, f in fs.items():
        try:
            f.result()
            logger.info(f"Successfully created topic: {topic}")
        except Exception as e:
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                pass
                
    asyncio.create_task(consume_all_events())

# --- FINAL REQUIREMENT: computeHourlyMetrics ---
@app.post("/internal/metrics/compute")
async def computeHourlyMetrics(
    target_hour_str: str = Query(None, description="ISO format hour, e.g., 2026-06-11T14:00:00")
):
    """Computes aggregates for a specific hour and saves them to hourly_order_metrics."""
    
    if target_hour_str:
        target_hour = datetime.fromisoformat(target_hour_str).replace(minute=0, second=0, microsecond=0)
    else:
        target_hour = datetime.utcnow().replace(minute=0, second=0, microsecond=0)
        
    next_hour = target_hour + timedelta(hours=1)

    async with async_session() as db:
        # 1. Total Orders Created
        res1 = await db.execute(text("""
            SELECT COUNT(*) FROM analytics_service.order_events_log 
            WHERE event_type IN ('ORDER_CREATED', 'order.created') 
            AND processed_at >= :start AND processed_at < :end
        """), {"start": target_hour, "end": next_hour})
        total_orders = res1.scalar() or 0

        # 2. Successful Orders & Revenue Extraction
        res2 = await db.execute(text("""
            SELECT payload FROM analytics_service.order_events_log 
            WHERE event_type IN ('PAYMENT_SUCCEEDED', 'payment.succeeded') 
            AND processed_at >= :start AND processed_at < :end
        """), {"start": target_hour, "end": next_hour})
        success_events = res2.fetchall()
        
        successful_orders = len(success_events)
        total_revenue = 0.0
        
        for event in success_events:
            try:
                p = event[0]
                if isinstance(p, str): p = json.loads(p)
                # Look for amount in the payload standard fields
                amount = float(p.get('totalAmount', p.get('amount', 0.0)))
                total_revenue += amount
            except Exception:
                pass

        # 3. Failed Orders (Cancelled or Payment Failed)
        res3 = await db.execute(text("""
            SELECT COUNT(*) FROM analytics_service.order_events_log 
            WHERE event_type IN ('ORDER_CANCELLED', 'order.cancelled', 'PAYMENT_FAILED', 'payment.failed') 
            AND processed_at >= :start AND processed_at < :end
        """), {"start": target_hour, "end": next_hour})
        failed_orders = res3.scalar() or 0

        # 4. Average Order Value
        avg_order_value = round(total_revenue / successful_orders, 2) if successful_orders > 0 else 0.0

        # 5. Upsert into your exact hourly_order_metrics table
        upsert_query = text("""
            INSERT INTO analytics_service.hourly_order_metrics 
            (id, hour_bucket, total_orders, total_revenue, successful_orders, failed_orders, avg_order_value, computed_at)
            VALUES (:id, :hour, :total, :rev, :success, :failed, :avg, :now)
            ON CONFLICT (hour_bucket) DO UPDATE SET 
                total_orders = EXCLUDED.total_orders,
                total_revenue = EXCLUDED.total_revenue,
                successful_orders = EXCLUDED.successful_orders,
                failed_orders = EXCLUDED.failed_orders,
                avg_order_value = EXCLUDED.avg_order_value,
                computed_at = EXCLUDED.computed_at
        """)
        
        await db.execute(upsert_query, {
            "id": str(uuid.uuid4()),
            "hour": target_hour,
            "total": total_orders,
            "rev": total_revenue,
            "success": successful_orders,
            "failed": failed_orders,
            "avg": avg_order_value,
            "now": datetime.utcnow()
        })
        await db.commit()

        logger.info(f"Metrics {target_hour}: {total_orders} total, {successful_orders} success, ${total_revenue} rev.")
        
    return {
        "hour_bucket": target_hour.isoformat(),
        "total_orders": total_orders,
        "total_revenue": total_revenue,
        "successful_orders": successful_orders,
        "failed_orders": failed_orders,
        "avg_order_value": avg_order_value
    }

@app.get("/health", status_code=200)
async def health(db: AsyncSession = Depends(lambda: async_session())):
    try:
        await db.execute(text("SELECT 1"))
        return {"status": "UP", "service": "analytics-service"}
    except Exception:
        return JSONResponse(status_code=503, content={"status": "DOWN"})