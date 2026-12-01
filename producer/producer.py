import requests
import json
from kafka import KafkaProducer

base_url = "https://dummyjson.com"

endpoints = {
    "products": f"{base_url}/products?limit=0",
    "carts": f"{base_url}/carts?limit=0",
    "users": f"{base_url}/users?limit=0",
}

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers=["localhost:29092"],
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

try:
    for name, url in endpoints.items():
        # Extract data from the API
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()

        # Define the records variable
        records = data.get(name, [])

        print(f"{name}: {len(records)} records extracted")

        # Send each record to Kafka
        for record in records:
            producer.send(f"ecommerce-{name}", value=record)

        # Wait for the messages to be sent
        producer.flush()

        print(f"Sent {len(records)} records to ecommerce-{name}")

finally:
    producer.close()
