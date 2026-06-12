import boto3
import json
import os

def handler(event, context):
    """Triggered by EventBridge to drop a sweep command into SQS."""
    # LocalStack v3 provides the hostname automatically to Lambdas
    endpoint = f"http://{os.environ.get('LOCALSTACK_HOSTNAME', 'localhost')}:4566"
    sqs = boto3.client('sqs', endpoint_url=endpoint, region_name='us-east-1')
    
    try:
        queue_url = sqs.get_queue_url(QueueName='reservation-expiry-queue')['QueueUrl']
        sqs.send_message(
            QueueUrl=queue_url,
            MessageBody=json.dumps({"action": "sweep_expired_reservations"})
        )
        print("Successfully dispatched expiry sweep job to SQS.")
    except Exception as e:
        print(f"Failed to dispatch sweep job: {e}")
        
    return {"statusCode": 200, "body": "Sweep dispatched"}