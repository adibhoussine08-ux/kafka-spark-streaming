"""
E-commerce event producer that simulates real-time user activity.
Produces clickstream and purchase events to Kafka topics.
"""

import json
import time
import random
import logging
from datetime import datetime
from dataclasses import dataclass, asdict
from typing import Optional
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"

TOPICS = {
    "clicks": "ecommerce.user.clicks",
    "purchases": "ecommerce.user.purchases",
    "cart_events": "ecommerce.cart.events",
}

PRODUCTS = [
    {"id": "P001", "name": "Laptop Pro 15", "category": "Electronics", "price": 1299.99},
    {"id": "P002", "name": "Wireless Earbuds", "category": "Electronics", "price": 89.99},
    {"id": "P003", "name": "Running Shoes", "category": "Sports", "price": 129.99},
    {"id": "P004", "name": "Coffee Maker", "category": "Kitchen", "price": 79.99},
    {"id": "P005", "name": "Python Cookbook", "category": "Books", "price": 49.99},
    {"id": "P006", "name": "Smart Watch", "category": "Electronics", "price": 299.99},
    {"id": "P007", "name": "Yoga Mat", "category": "Sports", "price": 39.99},
    {"id": "P008", "name": "Desk Lamp", "category": "Home", "price": 59.99},
]

PAGES = ["/home", "/search", "/product", "/cart", "/checkout", "/account", "/category"]
COUNTRIES = ["FR", "US", "GB", "DE", "MA", "CA", "JP", "BR"]


@dataclass
class ClickEvent:
    event_id: str
    user_id: str
    session_id: str
    page: str
    product_id: Optional[str]
    country: str
    device: str
    timestamp: str


@dataclass
class PurchaseEvent:
    event_id: str
    user_id: str
    order_id: str
    product_id: str
    product_name: str
    category: str
    price: float
    quantity: int
    total_amount: float
    country: str
    payment_method: str
    timestamp: str


def delivery_report(err, msg):
    if err is not None:
        logger.error(f"Delivery failed: {err}")
    else:
        logger.debug(f"Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


class EcommerceEventProducer:
    def __init__(self):
        self.producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
        self.user_pool = [f"user_{i:04d}" for i in range(1, 500)]
        self.session_pool = {}

    def _get_session(self, user_id: str) -> str:
        if user_id not in self.session_pool:
            self.session_pool[user_id] = f"sess_{random.randint(100000, 999999)}"
        return self.session_pool[user_id]

    def generate_click_event(self) -> ClickEvent:
        user_id = random.choice(self.user_pool)
        product = random.choice(PRODUCTS) if random.random() > 0.5 else None
        return ClickEvent(
            event_id=f"clk_{int(time.time() * 1000)}_{random.randint(1000, 9999)}",
            user_id=user_id,
            session_id=self._get_session(user_id),
            page=random.choice(PAGES),
            product_id=product["id"] if product else None,
            country=random.choice(COUNTRIES),
            device=random.choice(["mobile", "desktop", "tablet"]),
            timestamp=datetime.utcnow().isoformat(),
        )

    def generate_purchase_event(self) -> PurchaseEvent:
        product = random.choice(PRODUCTS)
        quantity = random.randint(1, 3)
        return PurchaseEvent(
            event_id=f"pch_{int(time.time() * 1000)}_{random.randint(1000, 9999)}",
            user_id=random.choice(self.user_pool),
            order_id=f"ORD_{random.randint(10000, 99999)}",
            product_id=product["id"],
            product_name=product["name"],
            category=product["category"],
            price=product["price"],
            quantity=quantity,
            total_amount=round(product["price"] * quantity, 2),
            country=random.choice(COUNTRIES),
            payment_method=random.choice(["credit_card", "paypal", "stripe", "apple_pay"]),
            timestamp=datetime.utcnow().isoformat(),
        )

    def produce_events(self, rate_per_second: int = 10):
        logger.info(f"Starting event production at {rate_per_second} events/sec")
        events_produced = 0

        while True:
            # Generate clicks more frequently than purchases (10:1 ratio)
            for _ in range(rate_per_second):
                if random.random() < 0.9:
                    event = self.generate_click_event()
                    topic = TOPICS["clicks"]
                else:
                    event = self.generate_purchase_event()
                    topic = TOPICS["purchases"]

                self.producer.produce(
                    topic=topic,
                    key=event.user_id,
                    value=json.dumps(asdict(event)),
                    on_delivery=delivery_report,
                )
                events_produced += 1

            self.producer.poll(0)

            if events_produced % 100 == 0:
                logger.info(f"Produced {events_produced} events total")

            time.sleep(1)


if __name__ == "__main__":
    producer = EcommerceEventProducer()
    producer.produce_events(rate_per_second=20)
