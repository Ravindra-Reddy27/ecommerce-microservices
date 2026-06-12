import os
import json
import logging
import asyncio
import boto3
import uuid
from datetime import datetime
from fastapi import FastAPI, Depends, Response
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy import select, text, update
from confluent_kafka import Producer, Consumer
from confluent_kafka.admin import AdminClient, NewTopic

from models import Base, PaymentTransaction

# Structured Logging
class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "service": "payment-service",
            "message": record.getMessage()
        })

logger = logging.getLogger("payment-service")
handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger.addHandler(handler)
logger.setLevel(logging.INFO)

app = FastAPI()

# Database Setup
engine = create_async_engine(os.getenv("DATABASE_URL"), echo=False)
async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

# Kafka & AWS Setup
kafka_producer = Producer({'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092")})
sqs_client = boto3.client(
    'sqs',
    endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566"),
    region_name=os.getenv("AWS_REGION", "us-east-1"),
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test")
)

async def initiate_payment(payload: dict):
    """Processes the order.confirmed event and initiates payment."""
    order_id = payload.get('orderId')
    amount = payload.get('totalAmount')
    currency = payload.get('currency', 'USD')
    user_id = payload.get('userId')
    idemp_key = payload.get('idempotencyKey')
    
    async with async_session() as db:
        # 1. Idempotency Check (DB level as per spec)
        result = await db.execute(
            select(PaymentTransaction).where(
                PaymentTransaction.order_id == order_id,
                PaymentTransaction.status.notin_(['FAILED', 'CANCELLED'])
            )
        )
        existing_tx = result.scalar_one_or_none()
        if existing_tx:
            logger.info(f"Payment already exists for order {order_id}. Skipping.")
            return

        # 2. Insert INITIATED transaction
        transaction = PaymentTransaction(
            order_id=order_id,
            amount=amount,
            currency=currency,
            idempotency_key=idemp_key
        )
        db.add(transaction)
        await db.commit()
        await db.refresh(transaction)
        
        # 3. Send message to SQS (Running synchronous boto3 in a thread)
        sqs_payload = {
            "transactionId": str(transaction.id),
            "orderId": order_id,
            "amount": amount,
            "currency": currency,
            "userId": user_id,
            "idempotencyKey": idemp_key
        }
        
        def send_to_sqs():
            queue_url = sqs_client.get_queue_url(QueueName='payment-processing-queue')['QueueUrl']
            sqs_client.send_message(
                QueueUrl=queue_url,
                MessageBody=json.dumps(sqs_payload)
            )
            
        try:
            await asyncio.to_thread(send_to_sqs)
            logger.info(f"Dispatched payment job to SQS for order {order_id}")
        except Exception as e:
            logger.error(f"Failed to send to SQS: {str(e)}")

        # 4. Publish Kafka Event
        kafka_event = {
            "eventId": str(uuid.uuid4()),
            "eventType": "PAYMENT_INITIATED",
            "orderId": order_id,
            "transactionId": str(transaction.id),
            "schemaVersion": "1.0"
        }
        kafka_producer.produce("payment.initiated", value=json.dumps(kafka_event).encode('utf-8'))
        kafka_producer.flush()

# --- SQS Background Worker Fulfiller (Updated with Simulated Failure) ---
async def process_payment_queue():
    """Polls SQS for payment jobs, simulates >10000 failures, and manages retries."""
    queue_name = 'payment-processing-queue'
    queue_url = None
    
    while not queue_url:
        try:
            queue_url = sqs_client.get_queue_url(QueueName=queue_name)['QueueUrl']
        except Exception:
            logger.warning(f"Queue {queue_name} not ready yet. Waiting 5s...")
            await asyncio.sleep(5)

    logger.info(f"Started polling {queue_name} for transaction fulfillment loops.")
    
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
                tx_id = body.get('transactionId')
                order_id = body.get('orderId')
                amount = float(body.get('amount', 0.0))
                
                logger.info(f"Processing settlement for order {order_id} (Amount: ${amount})")
                await asyncio.sleep(0.5) 
                
                async with async_session() as db:
                    result = await db.execute(select(PaymentTransaction).where(PaymentTransaction.id == tx_id))
                    transaction = result.scalar_one_or_none()
                    
                    if not transaction:
                        await asyncio.to_thread(sqs_client.delete_message, QueueUrl=queue_url, ReceiptHandle=msg['ReceiptHandle'])
                        continue

                    # --- REQUIREMENT #8: SIMULATED FAILURE & RETRY LOGIC ---
                    if amount > 10000.00:
                        transaction.retry_count += 1
                        logger.warning(f"Payment declined for {order_id} (>$10k). Attempt: {transaction.retry_count}/3")
                        
                        if transaction.retry_count >= 3:
                            # Hard Failure after 3 attempts
                            transaction.status = 'FAILED'
                            await db.commit()
                            
                            fail_event = {
                                "eventId": str(uuid.uuid4()),
                                "eventType": "PAYMENT_FAILED",
                                "orderId": order_id,
                                "transactionId": tx_id,
                                "reason": "High-value transaction declined after 3 attempts",
                                "schemaVersion": "1.0"
                            }
                            kafka_producer.produce("payment.failed", value=json.dumps(fail_event).encode('utf-8'))
                            kafka_producer.flush()
                            logger.error(f"Payment permanently FAILED for order {order_id}. Broadcasted payment.failed.")
                            
                            # Evict from queue to stop retrying
                            await asyncio.to_thread(sqs_client.delete_message, QueueUrl=queue_url, ReceiptHandle=msg['ReceiptHandle'])
                        else:
                            await db.commit()
                            # Delete and re-enqueue immediately for testing purposes
                            await asyncio.to_thread(sqs_client.delete_message, QueueUrl=queue_url, ReceiptHandle=msg['ReceiptHandle'])
                            sqs_client.send_message(QueueUrl=queue_url, MessageBody=json.dumps(body))
                            
                    else:
                        # --- SUCCESS PATH (< $10000) ---
                        transaction.status = 'SUCCESS'
                        await db.commit()
                        
                        success_event = {
                            "eventId": str(uuid.uuid4()),
                            "eventType": "PAYMENT_SUCCEEDED",
                            "orderId": order_id,
                            "transactionId": tx_id,
                            "schemaVersion": "1.0"
                        }
                        kafka_producer.produce("payment.succeeded", value=json.dumps(success_event).encode('utf-8'))
                        kafka_producer.flush()
                        
                        logger.info(f"Payment SUCCESS for order {order_id}. Broadcasted payment.succeeded.")
                        await asyncio.to_thread(sqs_client.delete_message, QueueUrl=queue_url, ReceiptHandle=msg['ReceiptHandle'])
                        
        except Exception as e:
            logger.error(f"Error in payment SQS worker execution: {e}")
            await asyncio.sleep(2)

async def consume_events():
    """Background task to consume order.confirmed events."""
    conf = {
        'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092"),
        'group.id': 'payment-service-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }
    consumer = Consumer(conf)
    consumer.subscribe(['order.confirmed'])

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            await asyncio.sleep(0.1)
            continue
        if msg.error():
            logger.error(f"Consumer error: {msg.error()}")
            continue

        payload = json.loads(msg.value().decode('utf-8'))
        logger.info(f"Received order.confirmed for order {payload.get('orderId')}")
        
        try:
            await initiate_payment(payload)
            consumer.commit(msg)
        except Exception as e:
            logger.error(f"Error processing payment initiation: {str(e)}")

@app.on_event("startup")
async def startup_event():
    admin_client = AdminClient({'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092")})
    topics_to_create = [
        NewTopic("order.confirmed", num_partitions=6, replication_factor=1),
        NewTopic("payment.initiated", num_partitions=6, replication_factor=1),
        NewTopic("payment.succeeded", num_partitions=6, replication_factor=1),
        NewTopic("payment.failed", num_partitions=6, replication_factor=1)
    ]
    fs = admin_client.create_topics(topics_to_create)
    for topic, f in fs.items():
        try:
            f.result()
        except Exception as e:
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                pass
                
    asyncio.create_task(consume_events())
    asyncio.create_task(process_payment_queue()) # Lift the worker thread

# --- Upgraded Production Health Probe ---
@app.get("/health", status_code=200)
async def health():
    health_status = {
        "status": "UP",
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "service": "payment-service",
        "dependencies": {
            "postgres": "DOWN",
            "sqs": "DOWN",
            "kafka": "DOWN"
        }
    }
    
    # 1. Check Database
    try:
        async with async_session() as db:
            await db.execute(text("SELECT 1"))
        health_status["dependencies"]["postgres"] = "UP"
    except Exception as e:
        logger.error(f"Health probe down for Postgres: {e}")
        health_status["status"] = "DEGRADED"

    # 2. Check SQS Queue Infrastructure
    try:
        await asyncio.to_thread(sqs_client.get_queue_url, QueueName='payment-processing-queue')
        health_status["dependencies"]["sqs"] = "UP"
    except Exception as e:
        logger.error(f"Health probe down for SQS: {e}")
        health_status["status"] = "DEGRADED"

    # 3. Check Kafka Cluster Brokers
    try:
        if kafka_producer.list_topics(timeout=2.0):
            health_status["dependencies"]["kafka"] = "UP"
    except Exception as e:
        logger.error(f"Health probe down for Kafka: {e}")
        health_status["status"] = "DEGRADED"

    if all(status == "DOWN" for status in health_status["dependencies"].values()):
        health_status["status"] = "DOWN"
        return JSONResponse(status_code=503, content=health_status)

    return health_status