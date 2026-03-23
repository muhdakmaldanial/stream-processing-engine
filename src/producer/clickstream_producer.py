"""
Clickstream Event Producer

Generates realistic e-commerce clickstream events and publishes
them to Kafka with Avro serialization.

Features:
    - Simulates realistic user sessions (browse → cart → purchase funnel)
    - Configurable throughput (events per second)
    - Idempotent producer for exactly-once delivery
    - Graceful shutdown with signal handling
"""

import json
import random
import signal
import sys
import time
import uuid
from datetime import datetime
from typing import Optional

import yaml
from confluent_kafka import Producer
from confluent_kafka.serialization import (
    SerializationContext,
    MessageField,
    StringSerializer,
)
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

from src.producer.event_models import ClickstreamEvent, EventType


class ClickstreamProducer:
    """
    Produces clickstream events to Kafka with Avro serialization.

    Args:
        config_path: Path to kafka.yml configuration file.
    """

    def __init__(self, config_path: str = "config/kafka.yml"):
        with open(config_path) as f:
            self.config = yaml.safe_load(f)

        self.topic = self.config["topics"]["clickstream"]
        self.running = True

        # Schema Registry client
        sr_client = SchemaRegistryClient({
            "url": self.config["schema_registry"]["url"],
        })

        # Load Avro schema
        with open("config/schemas/clickstream_v1.avsc") as f:
            schema_str = f.read()

        # Serializers
        self.key_serializer = StringSerializer("utf-8")
        self.value_serializer = AvroSerializer(
            sr_client,
            schema_str,
            lambda event, ctx: event.to_dict(),
        )

        # Idempotent producer config
        producer_config = {
            "bootstrap.servers": self.config["kafka"]["bootstrap_servers"],
            "enable.idempotence": True,
            "acks": "all",
            "retries": 5,
            "max.in.flight.requests.per.connection": 5,
            "linger.ms": 10,
            "batch.size": 16384,
            "compression.type": "snappy",
        }
        self.producer = Producer(producer_config)

        # Simulated user sessions
        self._active_sessions: dict[str, dict] = {}
        self._user_pool = [f"user-{i:05d}" for i in range(1, 1001)]
        self._pages = [
            "/", "/products", "/products/electronics", "/products/clothing",
            "/cart", "/checkout", "/search", "/account", "/deals",
        ]
        self._products = [f"PROD-{i:05d}" for i in range(1, 201)]

        # Graceful shutdown
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, signum, frame):
        print("\nShutting down producer gracefully...")
        self.running = False

    def _delivery_callback(self, err, msg):
        if err:
            print(f"DELIVERY FAILED: {err}")
        else:
            partition = msg.partition()
            offset = msg.offset()
            print(f"  → Delivered to partition {partition}, offset {offset}")

    def _generate_event(self) -> ClickstreamEvent:
        """Generate a single realistic clickstream event."""
        user_id = random.choice(self._user_pool)

        # Get or create session
        if user_id not in self._active_sessions or random.random() < 0.05:
            self._active_sessions[user_id] = {
                "session_id": str(uuid.uuid4()),
                "ip": f"{random.randint(1,255)}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(1,255)}",
                "events": [],
            }

        session = self._active_sessions[user_id]

        # Simulate funnel behavior
        prev_events = session["events"]
        if not prev_events:
            event_type = EventType.PAGE_VIEW
        elif prev_events[-1] == EventType.PAGE_VIEW:
            event_type = random.choices(
                [EventType.PAGE_VIEW, EventType.SEARCH, EventType.ADD_TO_CART],
                weights=[50, 30, 20],
            )[0]
        elif prev_events[-1] == EventType.ADD_TO_CART:
            event_type = random.choices(
                [EventType.PAGE_VIEW, EventType.PURCHASE, EventType.REMOVE_FROM_CART],
                weights=[30, 50, 20],
            )[0]
        else:
            event_type = random.choices(
                [EventType.PAGE_VIEW, EventType.SEARCH],
                weights=[60, 40],
            )[0]

        session["events"].append(event_type)
        if len(session["events"]) > 20:
            session["events"] = session["events"][-10:]

        product_id = random.choice(self._products) if event_type in (
            EventType.ADD_TO_CART, EventType.REMOVE_FROM_CART, EventType.PURCHASE
        ) else None

        user_agents = [
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) Safari/17.0",
            "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0) Mobile/15E148",
            "Mozilla/5.0 (Linux; Android 14) Chrome/120.0 Mobile",
        ]

        return ClickstreamEvent(
            event_id=str(uuid.uuid4()),
            user_id=user_id,
            session_id=session["session_id"],
            event_type=event_type.value,
            page_url=random.choice(self._pages),
            product_id=product_id,
            timestamp=int(datetime.utcnow().timestamp() * 1000),
            user_agent=random.choice(user_agents),
            ip_address=session["ip"],
            metadata={
                "referrer": random.choice(["google", "direct", "facebook", "email", ""]),
                "device_type": random.choice(["desktop", "mobile", "tablet"]),
            },
        )

    def produce(self, events_per_second: int = 100):
        """
        Start producing events at the specified rate.

        Args:
            events_per_second: Target throughput. Default 100 eps.
        """
        print(f"Starting producer: {events_per_second} events/sec → topic '{self.topic}'")
        print("Press Ctrl+C to stop.\n")

        interval = 1.0 / events_per_second
        event_count = 0
        start_time = time.time()

        while self.running:
            event = self._generate_event()

            self.producer.produce(
                topic=self.topic,
                key=self.key_serializer(event.user_id),
                value=self.value_serializer(
                    event,
                    SerializationContext(self.topic, MessageField.VALUE),
                ),
                on_delivery=self._delivery_callback,
            )

            event_count += 1
            if event_count % 100 == 0:
                elapsed = time.time() - start_time
                rate = event_count / elapsed
                print(f"[{datetime.utcnow().isoformat()}] Produced {event_count} events ({rate:.1f}/sec)")

            self.producer.poll(0)
            time.sleep(interval)

        # Flush remaining messages
        remaining = self.producer.flush(timeout=10)
        print(f"\nProducer stopped. Total events: {event_count}. Unflushed: {remaining}")


if __name__ == "__main__":
    producer = ClickstreamProducer()
    producer.produce(events_per_second=100)
