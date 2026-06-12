#!/bin/bash
echo "Initializing LocalStack AWS resources..."

# 1. Create SQS Queues
awslocal sqs create-queue --queue-name payment-processing-dlq

# Get the ARN of the DLQ to attach it to the main payment queue
DLQ_ARN=$(awslocal sqs get-queue-attributes --queue-url http://sqs.us-east-1.localhost.localstack.cloud:4566/000000000000/payment-processing-dlq --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

# Create the payment queue with the Dead Letter Queue configured
awslocal sqs create-queue --queue-name payment-processing-queue \
    --attributes '{"RedrivePolicy": "{\"deadLetterTargetArn\":\"'"$DLQ_ARN"'\",\"maxReceiveCount\":\"3\"}"}'

awslocal sqs create-queue --queue-name notification-email-queue
awslocal sqs create-queue --queue-name notification-sms-queue
awslocal sqs create-queue --queue-name reservation-expiry-queue
awslocal sqs create-queue --queue-name order-webhook-queue

# 2. Create SNS Topics
awslocal sns create-topic --name order-lifecycle-topic
awslocal sns create-topic --name payment-events-topic
awslocal sns create-topic --name inventory-alerts-topic

# 3. Create Subscriptions
TOPIC_ARN="arn:aws:sns:us-east-1:000000000000:order-lifecycle-topic"

awslocal sns subscribe --topic-arn $TOPIC_ARN --protocol sqs --notification-endpoint arn:aws:sqs:us-east-1:000000000000:notification-email-queue
awslocal sns subscribe --topic-arn $TOPIC_ARN --protocol sqs --notification-endpoint arn:aws:sqs:us-east-1:000000000000:notification-sms-queue

# Webhook subscription with a specific Filter Policy
awslocal sns subscribe \
    --topic-arn $TOPIC_ARN \
    --protocol sqs \
    --notification-endpoint arn:aws:sqs:us-east-1:000000000000:order-webhook-queue \
    --attributes '{"FilterPolicy": "{\"eventType\": [\"ORDER_COMPLETED\", \"ORDER_CANCELLED\"]}"}'

echo "LocalStack initialization successfully completed!"

# --- 4. Lambda and EventBridge Setup ---
echo "Packaging and deploying Lambda function..."

# Zip the Python script
cd /etc/localstack/init/ready.d/lambdas
zip expire_lambda.zip expire.py

# Create the Lambda Function
awslocal lambda create-function \
    --function-name expire-reservations \
    --runtime python3.11 \
    --handler expire.handler \
    --role arn:aws:iam::000000000000:role/lambda-role \
    --zip-file fileb://expire_lambda.zip \
    --timeout 10

# Create EventBridge Rule (Cron every 1 minute)
awslocal events put-rule \
    --name "every-minute-rule" \
    --schedule-expression "rate(1 minute)"

# Link EventBridge to Lambda
awslocal events put-targets \
    --rule "every-minute-rule" \
    --targets "Id"="1","Arn"="arn:aws:lambda:us-east-1:000000000000:function:expire-reservations"

echo "Lambda and EventBridge successfully configured!"