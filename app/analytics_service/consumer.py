"""Maintain simple business metrics from Kafka events."""

import argparse
import json
import os

from confluent_kafka import Consumer, KafkaError
from sqlalchemy.dialects.postgresql import insert as postgres_insert

from app.analytics_service.metrics import refresh_analytics_metrics
from app.analytics_service.models import ProcessedAnalyticsEvent
from app.order_service.database import SessionLocal, initialize_database
from app.order_service.models import Order


SUPPORTED_EVENTS = {"OrderCreated", "StockRejected", "PaymentSucceeded", "PaymentFailed"}


def apply_analytics_event(event: dict[str, object]) -> bool:
    """Apply one event once and return whether it changed the metrics."""
    event_id = event.get("event_id")
    event_type = event.get("event_type")
    order_id = event.get("order_id")
    if (
        not isinstance(event_id, str)
        or event_type not in SUPPORTED_EVENTS
        or not isinstance(order_id, str)
    ):
        return False

    initialize_database()
    with SessionLocal.begin() as session:
        if session.get(Order, order_id) is None:
            return False
        claim = session.execute(
            postgres_insert(ProcessedAnalyticsEvent)
            .values(event_id=event_id, event_type=event_type)
            .on_conflict_do_nothing(index_elements=[ProcessedAnalyticsEvent.event_id])
            .returning(ProcessedAnalyticsEvent.event_id)
        )
        if claim.scalar_one_or_none() is None:
            return False

        refresh_analytics_metrics(session)
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-messages", type=int)
    parser.add_argument("--offset-reset", choices=("earliest", "latest"), default="earliest")
    args = parser.parse_args()
    initialize_database()
    consumer = Consumer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "group.id": os.getenv("KAFKA_ANALYTICS_GROUP", "analytics-service"),
            "auto.offset.reset": args.offset_reset,
        }
    )
    consumer.subscribe(
        [
            os.getenv("KAFKA_ORDERS_TOPIC", "orders"),
            os.getenv("KAFKA_STOCK_TOPIC", "stock-events"),
            os.getenv("KAFKA_PAYMENT_TOPIC", "payment-events"),
        ]
    )
    processed_count = 0
    print("Analytics consumer is listening for business events.")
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
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if apply_analytics_event(event):
                processed_count += 1
                print(f"Counted {event['event_type']}")
            if args.max_messages is not None and processed_count >= args.max_messages:
                break
    except KeyboardInterrupt:
        print("Stopping analytics consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
