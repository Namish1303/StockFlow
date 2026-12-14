"""Reserve inventory in response to OrderCreated Kafka events."""

import argparse
import json
import os
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, Producer
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert as postgres_insert

from app.order_service.database import SessionLocal, initialize_database
from app.order_service.models import (
    InventoryItem,
    Order,
    ProcessedInventoryEvent,
)


def publish_stock_event(event: dict[str, object]) -> None:
    """Publish a reservation result to the stock-events topic."""
    topic = os.getenv("KAFKA_STOCK_TOPIC", "stock-events")
    producer = Producer(
        {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")}
    )
    producer.produce(
        topic,
        key=str(event["order_id"]),
        value=json.dumps(event),
    )
    if producer.flush(timeout=10):
        raise RuntimeError("Timed out while publishing the stock event")


def reserve_stock(event: dict[str, object]) -> dict[str, object] | None:
    """Apply one event atomically and return the event to publish.

    The conditional UPDATE is the important correctness rule: the database
    changes a quantity only when enough stock remains at that instant.
    """
    event_id = event.get("event_id")
    order_id = event.get("order_id")
    payload = event.get("payload")
    details = payload if isinstance(payload, dict) else event
    product_id = details.get("product_id")
    quantity = details.get("quantity")
    payment_should_succeed = details.get("payment_should_succeed", True)

    if not all(isinstance(value, str) for value in (event_id, order_id, product_id)):
        print("Skipping event without event_id, order_id, or product_id")
        return None
    if not isinstance(quantity, int) or quantity <= 0:
        print(f"Skipping event {event_id}: quantity must be a positive integer")
        return None

    initialize_database()
    with SessionLocal.begin() as session:
        claim = session.execute(
            postgres_insert(ProcessedInventoryEvent)
            .values(event_id=event_id, event_type="OrderCreated")
            .on_conflict_do_nothing(index_elements=[ProcessedInventoryEvent.event_id])
            .returning(ProcessedInventoryEvent.event_id)
        )
        if claim.scalar_one_or_none() is None:
            print(f"Duplicate event {event_id}; no stock change made")
            return None

        result = session.execute(
            update(InventoryItem)
            .where(
                InventoryItem.product_id == product_id,
                InventoryItem.available_quantity >= quantity,
            )
            .values(
                available_quantity=InventoryItem.available_quantity - quantity
            )
        )
        reserved = result.rowcount == 1
        event_type = "StockReserved" if reserved else "StockRejected"
        order = session.get(Order, order_id)
        if order is not None:
            order.status = "STOCK_RESERVED" if reserved else "REJECTED"
        result_event: dict[str, object] = {
            "event_id": str(uuid4()),
            "event_type": event_type,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "order_id": order_id,
            "payload": {
                "product_id": product_id,
                "quantity": quantity,
                "payment_should_succeed": payment_should_succeed,
                "reason": None if reserved else "INSUFFICIENT_STOCK",
            },
        }
    return result_event


def release_stock(event: dict[str, object]) -> dict[str, object] | None:
    """Return reserved units after a PaymentFailed event, exactly once."""
    event_id = event.get("event_id")
    order_id = event.get("order_id")
    payload = event.get("payload")
    details = payload if isinstance(payload, dict) else {}
    product_id = details.get("product_id")
    quantity = details.get("quantity")
    if not all(isinstance(value, str) for value in (event_id, order_id, product_id)):
        return None
    if not isinstance(quantity, int) or quantity <= 0:
        return None

    initialize_database()
    with SessionLocal.begin() as session:
        claim = session.execute(
            postgres_insert(ProcessedInventoryEvent)
            .values(event_id=event_id, event_type="PaymentFailed")
            .on_conflict_do_nothing(index_elements=[ProcessedInventoryEvent.event_id])
            .returning(ProcessedInventoryEvent.event_id)
        )
        if claim.scalar_one_or_none() is None:
            print(f"Duplicate payment failure {event_id}; no release made")
            return None
        result = session.execute(
            update(InventoryItem)
            .where(InventoryItem.product_id == product_id)
            .values(available_quantity=InventoryItem.available_quantity + quantity)
        )
        if result.rowcount != 1:
            print(f"Could not release stock for unknown product {product_id}")
            return None
    return {
        "event_id": str(uuid4()),
        "event_type": "StockReleased",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "order_id": order_id,
        "payload": {"product_id": product_id, "quantity": quantity},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-messages", type=int)
    parser.add_argument(
        "--offset-reset",
        choices=("earliest", "latest"),
        default=os.getenv("KAFKA_OFFSET_RESET", "earliest"),
        help="Where a new consumer group starts reading.",
    )
    args = parser.parse_args()
    if args.max_messages is not None and args.max_messages <= 0:
        parser.error("--max-messages must be greater than zero")

    consumer = Consumer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "group.id": os.getenv("KAFKA_INVENTORY_GROUP", "inventory-service"),
            "auto.offset.reset": args.offset_reset,
        }
    )
    consumer.subscribe(
        [
            os.getenv("KAFKA_ORDERS_TOPIC", "orders"),
            os.getenv("KAFKA_PAYMENT_TOPIC", "payment-events"),
        ]
    )
    processed_count = 0
    print("Inventory consumer is listening for OrderCreated events.")

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Kafka consumer error: {message.error()}")
                continue
            try:
                order_event = json.loads(message.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                print(f"Skipping invalid JSON at offset {message.offset()}: {error}")
                continue

            event_type = order_event.get("event_type")
            if event_type == "OrderCreated":
                result_event = reserve_stock(order_event)
            elif event_type == "PaymentFailed":
                result_event = release_stock(order_event)
            else:
                print(f"Ignoring event type {event_type}")
                result_event = None
            if result_event is not None:
                publish_stock_event(result_event)
                print(
                    f"{result_event['event_type']} for order "
                    f"{result_event['order_id']}"
                )
            processed_count += 1
            if args.max_messages is not None and processed_count >= args.max_messages:
                break
    except KeyboardInterrupt:
        print("Stopping inventory consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
