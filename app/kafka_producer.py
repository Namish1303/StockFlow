"""Send one JSON order event to the local Kafka orders topic."""

import argparse
import json
import os
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer


def delivery_report(error: object, message: object) -> None:
    """Print whether Kafka accepted the message."""
    if error is not None:
        print(f"Delivery failed: {error}")
        return

    print(
        "Delivered "
        f"event to {message.topic()} partition {message.partition()} "
        f"at offset {message.offset()}"
    )


def build_order_event(order_id: str, product_id: str, quantity: int) -> dict[str, object]:
    """Build the small JSON event used in Phase 2."""
    return {
        "event_id": str(uuid4()),
        "event_type": "OrderCreated",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "order_id": order_id,
        "product_id": product_id,
        "quantity": quantity,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--order-id", default="ORD-1001")
    parser.add_argument("--product-id", default="SHOE-001")
    parser.add_argument("--quantity", type=int, default=2)
    args = parser.parse_args()

    if args.quantity <= 0:
        parser.error("--quantity must be greater than zero")

    bootstrap_server = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_ORDERS_TOPIC", "orders")
    producer = Producer({"bootstrap.servers": bootstrap_server})

    try:
        producer.list_topics(timeout=5)
        event = build_order_event(args.order_id, args.product_id, args.quantity)
        producer.produce(
            topic,
            key=args.order_id,
            value=json.dumps(event),
            callback=delivery_report,
        )
        producer.flush(timeout=10)
    except Exception as error:
        print(f"Could not publish to Kafka at {bootstrap_server}: {error}")
        raise SystemExit(1) from error

    print(json.dumps(event, indent=2))


if __name__ == "__main__":
    main()
