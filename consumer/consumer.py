import json
import boto3

from kafka import KafkaConsumer
from datetime import datetime, timezone

# RustFS Client
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9002",
    aws_access_key_id="admin",
    aws_secret_access_key="password123",
)

# Map Kafka topics to RustFS buckets
topic_to_bucket = {
    "ecommerce-products": "ecommerce-products",
    "ecommerce-carts": "ecommerce-carts",
    "ecommerce-users": "ecommerce-users",
}

# Connect to Kafka
consumer = KafkaConsumer(
    *topic_to_bucket.keys(),
    bootstrap_servers=["localhost:29092"],
    enable_auto_commit=True,
    auto_offset_reset="earliest",
    group_id="rustfs-consumer",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
)

print("Waiting for Kafka messages...")


try:
    for message in consumer:
        topic = message.topic #topic = "ecommerce-products"
        bucket = topic_to_bucket[topic] #bucket = "products"

        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")

        key = f"bronze/{topic}/{timestamp}.json"

        data = json.dumps(message.value).encode("utf-8")

        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=data,
            ContentType="application/json",
        )

        print(f"Uploaded to RustFS: {bucket}/{key}")

except KeyboardInterrupt:
    print("\nConsumer stopped by user.")

finally:
    consumer.close()
