"""
ecommerce_producer.py
Simulates real-time e-commerce clickstream events and publishes to Kafka.
Events: page_view, product_click, add_to_cart, purchase, search
"""

import json
import random
import time
import uuid
from datetime import datetime
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "ecommerce_events"

PRODUCTS = [
    {"id": "P001", "name": "Wireless Headphones", "category": "Electronics", "price": 79.99},
    {"id": "P002", "name": "Running Shoes", "category": "Sports", "price": 129.99},
    {"id": "P003", "name": "Coffee Maker", "category": "Kitchen", "price": 49.99},
    {"id": "P004", "name": "Yoga Mat", "category": "Sports", "price": 34.99},
    {"id": "P005", "name": "Laptop Stand", "category": "Electronics", "price": 39.99},
    {"id": "P006", "name": "Water Bottle", "category": "Sports", "price": 24.99},
    {"id": "P007", "name": "Desk Lamp", "category": "Home", "price": 29.99},
    {"id": "P008", "name": "Backpack", "category": "Fashion", "price": 59.99},
]

SEARCH_TERMS = [
    "wireless headphones", "running gear", "home office", "kitchen appliances",
    "yoga equipment", "laptop accessories", "sports bottle", "led lamp"
]

EVENT_TYPES = ["page_view", "product_click", "add_to_cart", "purchase", "search"]
EVENT_WEIGHTS = [0.40, 0.25, 0.20, 0.10, 0.05]


def generate_event():
    event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS)[0]
    user_id = f"user_{random.randint(1000, 9999)}"
    session_id = str(uuid.uuid4())[:8]
    product = random.choice(PRODUCTS)
    timestamp = datetime.utcnow().isoformat()

    base = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "user_id": user_id,
        "session_id": session_id,
        "timestamp": timestamp,
        "device": random.choice(["mobile", "desktop", "tablet"]),
        "country": random.choice(["US", "UK", "CA", "AU", "DE"]),
    }

    if event_type == "page_view":
        base["page"] = random.choice(["home", "category", "product", "cart", "checkout"])

    elif event_type in ["product_click", "add_to_cart", "purchase"]:
        base["product_id"] = product["id"]
        base["product_name"] = product["name"]
        base["category"] = product["category"]
        base["price"] = product["price"]
        if event_type == "purchase":
            base["quantity"] = random.randint(1, 3)
            base["total_amount"] = round(product["price"] * base["quantity"], 2)
            base["payment_method"] = random.choice(["credit_card", "paypal", "apple_pay"])

    elif event_type == "search":
        base["search_term"] = random.choice(SEARCH_TERMS)
        base["results_count"] = random.randint(0, 150)

    return base


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )

    print(f"Publishing events to topic '{TOPIC}' on {KAFKA_BROKER}...")
    count = 0

    try:
        while True:
            event = generate_event()
            producer.send(TOPIC, key=event["user_id"], value=event)
            count += 1
            if count % 100 == 0:
                print(f"[{datetime.utcnow().isoformat()}] Published {count} events")
            time.sleep(random.uniform(0.05, 0.3))
    except KeyboardInterrupt:
        print(f"\nStopped. Total events published: {count}")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
