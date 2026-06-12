import os
import json
import logging
import asyncio
import boto3
import uuid
import httpx
import redis.asyncio as redis
from datetime import datetime
from fastapi import FastAPI, Depends
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy import text
from confluent_kafka import Consumer

# --- REQUIREMENT #17: Imported the new Webhook model ---
from models import Base, NotificationLog, WebhookDeliveryFailure

class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "service": "notification-service",
            "message": record.getMessage()
        })

logger = logging.getLogger("notification-service")
handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger.addHandler(handler)
logger.setLevel(logging.INFO)

app = FastAPI()

engine = create_async_engine(os.getenv("DATABASE_URL"), echo=False)
async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

redis_client = redis.Redis(
    host=os.getenv("REDIS_HOST", "redis"), 
    port=int(os.getenv("REDIS_PORT", 6379)), 
    decode_responses=True
)

sqs_client = boto3.client(
    'sqs',
    endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566"),
    region_name=os.getenv("AWS_REGION", "us-east-1"),
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test")
)

def resolveTemplate(template_key: str, data: dict) -> str:
    templates = {
        "ORDER_CREATED": "Hello, your order {orderId} has been successfully received and is PENDING.",
        "ORDER_CONFIRMED": "Great news! Stock is reserved and order {orderId} is CONFIRMED.",
        "PAYMENT_INITIATED": "We are currently processing the payment for order {orderId}.",
        "PAYMENT_SUCCEEDED": "Payment successful! Your order {orderId} is now COMPLETED and preparing for shipment.",
        "PAYMENT_FAILED": "Action Required: The payment for order {orderId} was declined after maximum retries.",
        "ORDER_CANCELLED": "Notice: Your order {orderId} has been CANCELLED (Reason: {reason})."
    }
    
    template = templates.get(template_key, "Update regarding your order {orderId}.")
    return template.format(
        orderId=data.get("orderId", "[UNKNOWN_ID]"),
        reason=data.get("reason", "System Action")
    )

async def consume_cluster_events():
    """Listens to cluster events and dispatches Notifications AND Webhooks."""
    conf = {
        'bootstrap.servers': os.getenv("KAFKA_BROKERS", "kafka:9092"),
        'group.id': 'notification-service-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }
    consumer = Consumer(conf)
    
    topics = [
        'order.created', 'order.confirmed', 'payment.initiated', 
        'payment.succeeded', 'payment.failed', 'order.cancelled'
    ]
    consumer.subscribe(topics)

    logger.info("Notification router listening to cluster events...")

    try:
        sqs_client.create_queue(QueueName='notification-email-queue')
        sqs_client.create_queue(QueueName='notification-sms-queue')
        # Ensure the new Webhook Queue is alive
        sqs_client.create_queue(QueueName='webhook-delivery-queue')
    except Exception:
        pass

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            await asyncio.sleep(0.1)
            continue
        if msg.error():
            continue

        try:
            topic = msg.topic()
            payload = json.loads(msg.value().decode('utf-8'))
            
            event_id = payload.get("eventId")
            idemp_key = None
            if event_id:
                idemp_key = f"processed_event:notification-service:{topic}:{event_id}"
                
                if await redis_client.exists(idemp_key):
                    logger.debug(f"Idempotency lock triggered. Skipping duplicate event {event_id} on {topic}")
                    consumer.commit(msg)
                    continue

            template_mapping = {
                'order.created': 'ORDER_CREATED',
                'order.confirmed': 'ORDER_CONFIRMED',
                'payment.initiated': 'PAYMENT_INITIATED',
                'payment.succeeded': 'PAYMENT_SUCCEEDED',
                'payment.failed': 'PAYMENT_FAILED',
                'order.cancelled': 'ORDER_CANCELLED'
            }
            
            template_key = template_mapping.get(topic)
            if template_key:
                # 1. Route standard notifications
                email_queue_url = sqs_client.get_queue_url(QueueName='notification-email-queue')['QueueUrl']
                sqs_client.send_message(
                    QueueUrl=email_queue_url,
                    MessageBody=json.dumps({
                        "channel": "EMAIL",
                        "templateKey": template_key,
                        "data": payload
                    })
                )

                # 2. Route Webhook Dispatch
                webhook_queue_url = sqs_client.get_queue_url(QueueName='webhook-delivery-queue')['QueueUrl']
                sqs_client.send_message(
                    QueueUrl=webhook_queue_url,
                    MessageBody=json.dumps({
                        "targetUrl": "http://non-existent-client-webhook.internal/api/webhook", # Deliberately bad URL to force failures
                        "attempts": 0,
                        "data": payload
                    })
                )
            
            if idemp_key:
                await redis_client.setex(idemp_key, 86400, "1")
                
            consumer.commit(msg)
        except Exception as e:
            logger.error(f"Failed to route messages to SQS: {e}")
            consumer.commit(msg)

# --- REQUIREMENT #17: Dedicated Webhook Poller ---
async def process_webhook_queue():
    """Polls SQS, attempts HTTP POSTs, tracks retries, and logs failures at 5."""
    queue_url = None
    while not queue_url:
        try:
            queue_url = sqs_client.get_queue_url(QueueName='webhook-delivery-queue')['QueueUrl']
        except Exception:
            await asyncio.sleep(5)

    logger.info("Started long-polling webhook-delivery-queue")
    
    while True:
        try:
            response = await asyncio.to_thread(
                sqs_client.receive_message,
                QueueUrl=queue_url,
                MaxNumberOfMessages=5,
                WaitTimeSeconds=5
            )
            
            messages = response.get('Messages', [])
            for msg in messages:
                body = json.loads(msg['Body'])
                target_url = body.get('targetUrl')
                attempts = body.get('attempts', 0)
                data = body.get('data', {})
                order_id = data.get('orderId', 'UNKNOWN')
                
                try:
                    # Attempt to deliver the webhook
                    async with httpx.AsyncClient() as client:
                        resp = await client.post(target_url, json=data, timeout=3.0)
                        resp.raise_for_status()
                        
                    logger.info(f"[WEBHOOK SENT] Successfully delivered payload for order {order_id}")
                    
                    # Cleanup on success
                    await asyncio.to_thread(sqs_client.delete_message, QueueUrl=queue_url, ReceiptHandle=msg['ReceiptHandle'])
                    
                except httpx.RequestError as e:
                    attempts += 1
                    logger.warning(f"[WEBHOOK FAILED] Delivery to {target_url} failed. Attempt {attempts}/5.")
                    
                    if attempts >= 5:
                        logger.error(f"[WEBHOOK DEAD] Exhausted 5 attempts for order {order_id}. Logging to Database.")
                        
                        # Log to DB as per specification
                        async with async_session() as db:
                            failure_log = WebhookDeliveryFailure(
                                order_id=order_id,
                                target_url=target_url,
                                payload=data,
                                attempts=attempts,
                                failed_at=datetime.utcnow()
                            )
                            db.add(failure_log)
                            await db.commit()
                            
                        # Cleanup (Evict from queue since it's now in the failure table)
                        await asyncio.to_thread(sqs_client.delete_message, QueueUrl=queue_url, ReceiptHandle=msg['ReceiptHandle'])
                    else:
                        # Re-enqueue with updated attempt count
                        body['attempts'] = attempts
                        await asyncio.to_thread(sqs_client.send_message, QueueUrl=queue_url, MessageBody=json.dumps(body))
                        await asyncio.to_thread(sqs_client.delete_message, QueueUrl=queue_url, ReceiptHandle=msg['ReceiptHandle'])

        except Exception as e:
            logger.error(f"Error processing webhook queue: {e}")
            await asyncio.sleep(2)

async def process_sqs_messages(queue_name: str, channel: str):
    """(Existing notification poller)"""
    queue_url = None
    while not queue_url:
        try:
            queue_url = sqs_client.get_queue_url(QueueName=queue_name)['QueueUrl']
        except Exception:
            await asyncio.sleep(5)

    while True:
        try:
            response = await asyncio.to_thread(
                sqs_client.receive_message,
                QueueUrl=queue_url,
                MaxNumberOfMessages=5,
                WaitTimeSeconds=5
            )
            
            messages = response.get('Messages', [])
            for msg in messages:
                body = json.loads(msg['Body'])
                
                if "Message" in body:
                    body = json.loads(body["Message"])

                msg_channel = body.get('channel', channel)
                template_key = body.get('templateKey', 'UNKNOWN')
                data = body.get('data', {})
                order_id = data.get('orderId', 'UNKNOWN')
                user_id = data.get('userId') or '00000000-0000-0000-0000-000000000000'
                
                resolved_message = resolveTemplate(template_key, data)
                
                logger.info(f"[{msg_channel} SENT] To: User | Order: {order_id} | Content: '{resolved_message}'")
                
                async with async_session() as db:
                    log_entry = NotificationLog(
                        user_id=user_id,
                        order_id=order_id,
                        channel=msg_channel,
                        template_key=template_key,
                        payload={"content": resolved_message}, 
                        status='SENT',
                        sent_at=datetime.utcnow()
                    )
                    db.add(log_entry)
                    await db.commit()

                await asyncio.to_thread(
                    sqs_client.delete_message,
                    QueueUrl=queue_url,
                    ReceiptHandle=msg['ReceiptHandle']
                )
        except Exception as e:
            logger.error(f"Error processing {queue_name}: {e}")
            await asyncio.sleep(2)

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(consume_cluster_events())
    asyncio.create_task(process_sqs_messages('notification-email-queue', 'EMAIL'))
    asyncio.create_task(process_sqs_messages('notification-sms-queue', 'SMS'))
    asyncio.create_task(process_webhook_queue()) # Lift the Webhook worker!

@app.get("/health", status_code=200)
async def health(db: AsyncSession = Depends(lambda: async_session())):
    health_status = {
        "status": "UP",
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "service": "notification-service",
        "dependencies": {
            "postgres": "DOWN",
            "sqs": "DOWN",
            "kafka": "DOWN"
        }
    }
    
    try:
        await db.execute(text("SELECT 1"))
        health_status["dependencies"]["postgres"] = "UP"
    except Exception as e:
        health_status["status"] = "DEGRADED"

    try:
        await asyncio.to_thread(sqs_client.get_queue_url, QueueName='notification-email-queue')
        health_status["dependencies"]["sqs"] = "UP"
    except Exception as e:
        health_status["status"] = "DEGRADED"

    if all(status == "DOWN" for status in health_status["dependencies"].values()):
        health_status["status"] = "DOWN"
        return JSONResponse(status_code=503, content=health_status)

    return health_status