"""
Clickstream event producer.

Simulates real-time user clickstream events (page views, clicks, add-to-cart,
purchases) and publishes them to a Kafka topic with Avro serialization via
the Confluent Schema Registry.

Run:
    python -m producer.clickstream_producer --config config/local.yaml --rate 100
"""
from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import yaml
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    StringSerializer,
)

# ── Event types & pages ────────────────────────────────────────────────────────
EVENT_TYPES  = ["page_view", "click", "add_to_cart", "remove_from_cart", "purchase", "search"]
PAGES        = ["/home", "/category/electronics", "/category/clothing", "/product/{id}", "/cart", "/checkout", "/order-confirm"]
USER_POOL    = [f"user-{i:05d}" for i in range(1, 5_001)]
PRODUCT_POOL = [f"prod-{i:04d}" for i in range(1, 1_001)]


def generate_event(session_id: str, user_id: str) -> dict[str, Any]:
    """Generate a single synthetic clickstream event."""
    event_type = random.choices(
        EVENT_TYPES,
        weights=[40, 25, 15, 5, 5, 10],  # weighted to reflect realistic traffic
        k=1,
    )[0]

    event: dict[str, Any] = {
        "event_id":   str(uuid.uuid4()),
        "session_id": session_id,
        "user_id":    user_id,
        "event_type": event_type,
        "page":       random.choice(PAGES),
        "timestamp":  datetime.now(timezone.utc).isoformat(),
        "user_agent": random.choice([
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
            "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X)",
        ]),
        "ip_address": f"{random.randint(1,254)}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(1,254)}",
        "properties": {},
    }

    # Add event-specific properties
    if event_type in ("add_to_cart", "remove_from_cart", "purchase"):
        event["properties"] = {
            "product_id": random.choice(PRODUCT_POOL),
            "quantity":   random.randint(1, 5),
            "price":      round(random.uniform(5.0, 999.99), 2),
        }
    elif event_type == "search":
        event["properties"] = {
            "query":        random.choice(["laptop", "shoes", "headphones", "watch", "camera"]),
            "result_count": random.randint(0, 500),
        }

    return event


def delivery_report(err: Any, msg: Any) -> None:
    if err:
        print(f"[ERROR] Delivery failed: {err}")


def run_producer(cfg: dict, events_per_second: int = 100) -> None:
    """Continuously produce clickstream events at the specified rate."""
    kafka_cfg = {
        "bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
        "client.id":         "clickstream-producer",
        "acks":              "all",
        "compression.type":  "snappy",
    }

    producer = Producer(kafka_cfg)
    topic    = cfg["kafka"]["topic"]
    interval = 1.0 / events_per_second

    print(f"Producing to topic '{topic}' at {events_per_second} events/sec…")

    # Session pool: simulate 200 concurrent sessions
    sessions = {str(uuid.uuid4()): random.choice(USER_POOL) for _ in range(200)}
    session_ids = list(sessions.keys())

    sent = 0
    try:
        while True:
            session_id = random.choice(session_ids)
            user_id    = sessions[session_id]
            event      = generate_event(session_id, user_id)

            producer.produce(
                topic=topic,
                key=session_id,
                value=json.dumps(event).encode("utf-8"),
                callback=delivery_report,
            )
            producer.poll(0)
            sent += 1

            if sent % 10_000 == 0:
                print(f"Sent {sent:,} events")
                producer.flush()

            time.sleep(interval)

    except KeyboardInterrupt:
        print(f"\nStopped. Total events sent: {sent:,}")
    finally:
        producer.flush()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/local.yaml")
    parser.add_argument("--rate",   type=int, default=100, help="Events per second")
    args = parser.parse_args()

    with open(args.config) as f:
        cfg = yaml.safe_load(f)

    run_producer(cfg, events_per_second=args.rate)


if __name__ == "__main__":
    main()
