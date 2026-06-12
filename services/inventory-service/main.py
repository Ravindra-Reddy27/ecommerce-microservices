import os
import json
import logging
import asyncio
import boto3
import uuid
from datetime import datetime, timedelta
from fastapi import FastAPI, HTTPException, Depends
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy import select, update, text
import redis.asyncio as redis
from confluent_kafka import Producer, Consumer
from confluent_kafka.admin import AdminClient, NewTopic

from models import Base, Product, StockReservation, StockMovement

# Logging setup
class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "service": "inventory-service",
            "message": record.getMessage()
        })

logger = logging.getLogger("inventory-service")
handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger.addHandler(handler)
logger.setLevel(logging.INFO)

app = FastAPI()

# Database & Redis Setup
engine = create_async_engine(os.getenv("DATABASE_URL"), echo=False)
async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
redis_client = redis.Redis(host=os.getenv("REDIS_HOST", "redis"), port=int(os.getenv("REDIS_PORT", 6379)), decode_responses=True)
kafka_producer = Producer({'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092")})

# AWS SQS Setup
sqs_client = boto3.client(
    'sqs',
    endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566"),
    region_name=os.getenv("AWS_REGION", "us-east-1"),
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test")
)

async def get_db():
    async with async_session() as session:
        yield session

@app.get("/internal/products")
async def list_products(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Product))
    return result.scalars().all()

@app.get("/internal/products/{product_id}")
async def get_product(product_id: str, db: AsyncSession = Depends(get_db)):
    cache_key = f"product:stock:{product_id}"
    cached = await redis_client.get(cache_key)
    if cached:
        return json.loads(cached)

    result = await db.execute(select(Product).where(Product.id == product_id))
    product = result.scalar_one_or_none()
    if not product:
        raise HTTPException(status_code=404, detail="Product not found")
    
    available = product.total_stock - product.reserved_stock
    data = {
        "id": str(product.id), "sku": product.sku, "name": product.name,
        "totalStock": product.total_stock, "reservedStock": product.reserved_stock,
        "availableStock": available
    }
    await redis_client.setex(cache_key, 60, json.dumps(data))
    return data

# --- SQS Expiry Sweeper ---
async def process_expiry_sweeps():
    """Polls SQS for the sweep command sent by EventBridge/Lambda."""
    queue_name = 'reservation-expiry-queue'
    queue_url = None
    
    while not queue_url:
        try:
            queue_url = sqs_client.get_queue_url(QueueName=queue_name)['QueueUrl']
        except Exception as e:
            logger.warning(f"Queue {queue_name} not ready yet. Waiting 5s...")
            await asyncio.sleep(5)

    logger.info(f"Started polling {queue_name}")
    
    while True:
        try:
            response = await asyncio.to_thread(
                sqs_client.receive_message,
                QueueUrl=queue_url,
                MaxNumberOfMessages=1,
                WaitTimeSeconds=5
            )
            
            messages = response.get('Messages', [])
            for msg in messages:
                body = json.loads(msg['Body'])
                if body.get("action") == "sweep_expired_reservations":
                    logger.info("Executing periodic expired reservation sweep...")
                    async with async_session() as db:
                        await sweep_expired_reservations(db)
                
                await asyncio.to_thread(
                    sqs_client.delete_message,
                    QueueUrl=queue_url,
                    ReceiptHandle=msg['ReceiptHandle']
                )
        except Exception as e:
            logger.error(f"Error processing sweep queue: {e}")
            await asyncio.sleep(5)

async def sweep_expired_reservations(db: AsyncSession):
    """Finds expired locks, returns the stock, and cancels the order."""
    now = datetime.utcnow()
    
    result = await db.execute(
        select(StockReservation).where(
            StockReservation.status == 'ACTIVE',
            StockReservation.expires_at <= now
        )
    )
    expired_reservations = result.scalars().all()
    
    if not expired_reservations:
        return

    orders_to_cancel = set()
    
    for res in expired_reservations:
        res.status = 'EXPIRED'
        
        product_res = await db.execute(select(Product).where(Product.id == res.product_id))
        product = product_res.scalar_one()
        product.reserved_stock -= res.quantity
        product.version += 1
        
        db.add(StockMovement(
            product_id=res.product_id, movement_type='RELEASE',
            quantity_delta=-res.quantity, reference_id=res.order_id, reference_type='ORDER'
        ))
        
        await redis_client.delete(f"product:stock:{res.product_id}")
        orders_to_cancel.add(res.order_id)
        
    await db.commit()
    
    for order_id in orders_to_cancel:
        cancel_event = {
            "eventId": str(uuid.uuid4()),
            "eventType": "ORDER_CANCELLED",
            "orderId": str(order_id),
            "reason": "Reservation expired"
        }
        kafka_producer.produce("order.cancelled", value=json.dumps(cancel_event).encode('utf-8'))
    
    kafka_producer.flush()
    logger.info(f"Swept {len(expired_reservations)} reservations across {len(orders_to_cancel)} orders.")

# --- Stock Deduction on Completion Fulfiller (Requirement #7) ---
async def deduct_stock_on_completion(db: AsyncSession, order_id: str) -> bool:
    """Finds active order reservations, converts them to SALE events, and reduces total_stock permanently."""
    result = await db.execute(
        select(StockReservation).where(
            StockReservation.order_id == order_id,
            StockReservation.status == 'ACTIVE'
        )
    )
    reservations = result.scalars().all()
    
    if not reservations:
        logger.warning(f"No active stock reservations found to close for completed order {order_id}")
        return False

    for res in reservations:
        res.status = 'COMPLETED'
        
        prod_res = await db.execute(select(Product).where(Product.id == res.product_id))
        product = prod_res.scalar_one_or_none()
        
        if product:
            # Shift the stock permanently out of totals and current active reserves
            product.total_stock -= res.quantity
            product.reserved_stock -= res.quantity
            product.version += 1
            
            # Insert the formal 'SALE' tracking record
            db.add(StockMovement(
                product_id=res.product_id,
                movement_type='SALE',
                quantity_delta=-res.quantity,
                reference_id=order_id,
                reference_type='ORDER'
            ))
            await redis_client.delete(f"product:stock:{res.product_id}")
            
    await db.commit()
    logger.info(f"Successfully finalized total_stock drawdown (SALE) for order {order_id}")
    return True

# --- Unified Kafka Ingestion Routing (Updated for Multi-Topic) ---
async def consume_events():
    conf = {
        'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092"),
        'group.id': 'inventory-service-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False 
    }
    consumer = Consumer(conf)
    # Aggressively subscribe to order creations AND successful payment signals
    consumer.subscribe(['order.created', 'payment.succeeded'])

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            await asyncio.sleep(0.1)
            continue
        if msg.error():
            continue

        topic = msg.topic()
        raw_value = msg.value().decode('utf-8')
        success = False
        last_error = ""

        try:
            payload = json.loads(raw_value)
            
            if topic == 'order.created':
                # Existing reservation loop with 3 localized internal retries
                for attempt in range(1, 4):
                    try:
                        event_id = payload.get("eventId", "unknown")
                        idemp_key = f"processed_event:inventory-service-group:order.created:{event_id}"
                        
                        if await redis_client.exists(idemp_key):
                            success = True
                            break

                        async with async_session() as db:
                            reserve_success = await reserve_stock(db, payload)
                        
                        if reserve_success:
                            await redis_client.setex(idemp_key, 3600, "1")
                        else:
                            fail_event = {"orderId": payload.get('orderId'), "reason": "Insufficient stock"}
                            kafka_producer.produce("inventory.reservation_failed", value=json.dumps(fail_event).encode('utf-8'))
                            kafka_producer.flush()
                            
                        success = True
                        break

                    except Exception as e:
                        logger.warning(f"Processing attempt {attempt} failed: {e}")
                        last_error = str(e)
                        await asyncio.sleep(0.1)

                if not success:
                    logger.error(f"Message failed 3 times. Routing to dead.letter.queue. Error: {last_error}")
                    dlq_message = {
                        "eventType": "DEAD_LETTER",
                        "original_topic": msg.topic(),
                        "original_partition": msg.partition(),
                        "original_offset": str(msg.offset()),
                        "failed_at": datetime.utcnow().isoformat(),
                        "error_message": last_error,
                        "retry_count": 3,
                        "payload": raw_value 
                    }
                    kafka_producer.produce('dead.letter.queue', value=json.dumps(dlq_message).encode('utf-8'))
                    kafka_producer.flush()

            elif topic == 'payment.succeeded':
                order_id = payload.get('orderId')
                logger.info(f"Received payment.succeeded event for order {order_id}. Running inventory markdown.")
                async with async_session() as db:
                    await deduct_stock_on_completion(db, order_id)

            consumer.commit(msg)

        except Exception as e:
            logger.error(f"Failed to route incoming event from {topic}: {e}")
            consumer.commit(msg) # Discard broken payload to prevent cluster blocking

async def reserve_stock(db: AsyncSession, payload: dict) -> bool:
    order_id = payload['orderId']
    items = payload['items']
    
    for attempt in range(3):
        try:
            reservations = []
            movements = []
            
            for item in items:
                result = await db.execute(select(Product).where(Product.id == item['productId']))
                product = result.scalar_one_or_none()
                
                if not product or (product.total_stock - product.reserved_stock) < item['quantity']:
                    await db.rollback()
                    return False

                current_version = product.version

                stmt = update(Product).where(
                    Product.id == item['productId'], 
                    Product.version == current_version
                ).values(
                    reserved_stock=Product.reserved_stock + item['quantity'],
                    version=Product.version + 1
                )
                
                res = await db.execute(stmt)
                if res.rowcount == 0:
                    raise Exception("Concurrent modification detected")

                reservations.append(StockReservation(
                    order_id=order_id, product_id=item['productId'], quantity=item['quantity'],
                    expires_at=datetime.utcnow() + timedelta(minutes=10) # 10 minute safe operational checkout time
                ))
                movements.append(StockMovement(
                    product_id=item['productId'], movement_type='RESERVATION',
                    quantity_delta=item['quantity'], reference_id=order_id, reference_type='ORDER'
                ))

            db.add_all(reservations)
            db.add_all(movements)
            await db.commit()
            
            for item in items:
                await redis_client.delete(f"product:stock:{item['productId']}")
                
            kafka_producer.produce("inventory.reserved", value=json.dumps({"orderId": order_id}).encode('utf-8'))
            kafka_producer.flush()
            return True

        except Exception as e:
            await db.rollback()
            if attempt < 2:
                await asyncio.sleep(0.05)
            
    return False

@app.on_event("startup")
async def startup_event():
    admin_client = AdminClient({'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092")})
    topics_to_create = [
        NewTopic("order.created", num_partitions=6, replication_factor=1),
        NewTopic("payment.succeeded", num_partitions=6, replication_factor=1), # Proactively check completion queue topic setup
        NewTopic("inventory.reserved", num_partitions=6, replication_factor=1),
        NewTopic("inventory.reservation_failed", num_partitions=6, replication_factor=1)
    ]
    fs = admin_client.create_topics(topics_to_create)
    for topic, f in fs.items():
        try:
            f.result()
        except Exception:
            pass

    asyncio.create_task(consume_events())
    asyncio.create_task(process_expiry_sweeps())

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
    
    try:
        await db.execute(text("SELECT 1"))
        health_status["dependencies"]["postgres"] = "UP"
    except Exception as e:
        logger.error(f"Health probe failed for Postgres: {e}")
        health_status["status"] = "DEGRADED"

    try:
        if await redis_client.ping():
            health_status["dependencies"]["redis"] = "UP"
    except Exception as e:
        logger.error(f"Health probe failed for Redis: {e}")
        health_status["status"] = "DEGRADED"

    try:
        if kafka_producer.list_topics(timeout=2.0):
            health_status["dependencies"]["kafka"] = "UP"
    except Exception as e:
        logger.error(f"Health probe failed for Kafka: {e}")
        health_status["status"] = "DEGRADED"

    if all(status == "DOWN" for status in health_status["dependencies"].values()):
        health_status["status"] = "DOWN"
        return JSONResponse(status_code=503, content=health_status)

    return health_status