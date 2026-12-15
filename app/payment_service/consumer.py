"""Simulate payment for StockReserved events."""

import argparse
import json
import os
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, Producer
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as postgres_insert

from app.order_service.database import SessionLocal, initialize_database
from app.order_service.models import Order, ProcessedPaymentEvent


def publish_payment_event(event: dict[str, object]) -> None:
    """Publish a payment result for the order and inventory services."""
    producer = Producer(
        {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")}
    )
    producer.produce(
        os.getenv("KAFKA_PAYMENT_TOPIC", "payment-events"),
        key=str(event["order_id"]),
        value=json.dumps(event),
    )
    if producer.flush(timeout=10):
        raise RuntimeError("Timed out while publishing the payment event")


def simulate_payment(event: dict[str, object]) -> dict[str, object] | None:
    """Update the order and return a deterministic payment result."""
    event_id = event.get("event_id")
    order_id = event.get("order_id")
    payload = event.get("payload")
    details = payload if isinstance(payload, dict) else {}
    if not isinstance(event_id, str) or not isinstance(order_id, str):
        return None

    initialize_database()
    with SessionLocal.begin() as session:
        claim = session.execute(
            postgres_insert(ProcessedPaymentEvent)
            .values(event_id=event_id, event_type="StockReserved")
            .on_conflict_do_nothing(index_elements=[ProcessedPaymentEvent.event_id])
            .returning(ProcessedPaymentEvent.event_id)
        )
        if claim.scalar_one_or_none() is None:
            print(f"Duplicate payment event {event_id}; no payment change made")
            return None
        order = session.scalar(select(Order).where(Order.order_id == order_id))
        if order is None:
            print(f"Order {order_id} was not found; payment skipped")
            return None

        order.status = "PAYMENT_PENDING"
        succeeds = order.payment_should_succeed
        payment_type = "PaymentSucceeded" if succeeds else "PaymentFailed"
        if succeeds:
            order.status = "CONFIRMED"
        else:
            order.status = "CANCELLED"
        result_event: dict[str, object] = {
            "event_id": str(uuid4()),
            "event_type": payment_type,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "order_id": order_id,
            "payload": {
                "product_id": details.get("product_id", order.product_id),
                "quantity": details.get("quantity", order.quantity),
                "unit_price": str(order.unit_price),
                "reason": None if succeeds else "PAYMENT_FAILED_SIMULATION",
            },
        }
    return result_event


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-messages", type=int)
    parser.add_argument(
        "--offset-reset",
        choices=("earliest", "latest"),
        default=os.getenv("KAFKA_OFFSET_RESET", "earliest"),
    )
    args = parser.parse_args()
    if args.max_messages is not None and args.max_messages <= 0:
        parser.error("--max-messages must be greater than zero")

    consumer = Consumer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "group.id": os.getenv("KAFKA_PAYMENT_GROUP", "payment-service"),
            "auto.offset.reset": args.offset_reset,
        }
    )
    consumer.subscribe([os.getenv("KAFKA_STOCK_TOPIC", "stock-events")])
    processed_count = 0
    print("Payment consumer is listening for StockReserved events.")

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
                event = json.loads(message.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                print(f"Skipping invalid JSON at offset {message.offset()}: {error}")
                continue
            if event.get("event_type") != "StockReserved":
                continue
            result_event = simulate_payment(event)
            if result_event is not None:
                publish_payment_event(result_event)
                print(f"{result_event['event_type']} for order {result_event['order_id']}")
            processed_count += 1
            if args.max_messages is not None and processed_count >= args.max_messages:
                break
    except KeyboardInterrupt:
        print("Stopping payment consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
