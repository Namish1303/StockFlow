"""Maintain business metrics, per-product stats, and stockout alerts from Kafka events."""

import argparse
import json
import os
from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, Producer
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from app.analytics_service.models import (
    AnalyticsMetric,
    ProcessedAnalyticsEvent,
    ProductStockStats,
)
from app.analytics_service.predictor import (
    generate_stockout_prediction,
    get_alert_threshold,
)
from app.order_service.database import SessionLocal, initialize_database
from app.order_service.models import InventoryItem


SUPPORTED_EVENTS = {
    "OrderCreated",
    "StockReserved",
    "StockRejected",
    "StockReleased",
    "PaymentSucceeded",
    "PaymentFailed",
}


def _claim_analytics_event(session: Session, event_id: str, event_type: str) -> bool:
    """Record an event_id once; return False if already processed."""
    dialect_name = session.get_bind().dialect.name
    if dialect_name == "postgresql":
        claim = session.execute(
            postgres_insert(ProcessedAnalyticsEvent)
            .values(event_id=event_id, event_type=event_type)
            .on_conflict_do_nothing(index_elements=[ProcessedAnalyticsEvent.event_id])
            .returning(ProcessedAnalyticsEvent.event_id)
        )
        return claim.scalar_one_or_none() is not None

    if session.get(ProcessedAnalyticsEvent, event_id) is not None:
        return False
    session.add(ProcessedAnalyticsEvent(event_id=event_id, event_type=event_type))
    try:
        session.flush()
    except IntegrityError:
        return False
    return True


def _get_alert_cooldown_seconds() -> int:
    """Read the minimum interval between event-driven LLM predictions."""
    raw = os.getenv("LLM_ALERT_COOLDOWN_SECONDS", "60")
    try:
        return max(0, int(raw))
    except ValueError:
        return 60


def apply_analytics_event(
    event: dict[str, object],
    *,
    session_factory: sessionmaker[Session] = SessionLocal,
    skip_init: bool = False,
) -> bool:
    """Apply one event once and return whether it changed metrics or product stats."""
    event_id = event.get("event_id")
    event_type = event.get("event_type")
    if not isinstance(event_id, str) or event_type not in SUPPORTED_EVENTS:
        return False

    if not skip_init:
        initialize_database()

    with session_factory.begin() as session:
        if not _claim_analytics_event(session, event_id, event_type):
            return False

        metrics = session.get(AnalyticsMetric, 1)
        if metrics is None:
            metrics = AnalyticsMetric(metric_id=1)
            session.add(metrics)
            session.flush()

        payload = event.get("payload")
        details = payload if isinstance(payload, dict) else event
        if event_type == "OrderCreated":
            metrics.total_orders += 1
        elif event_type == "StockRejected":
            metrics.rejected_orders += 1
        elif event_type == "PaymentSucceeded":
            metrics.confirmed_orders += 1
            metrics.sales_total += Decimal(str(details.get("unit_price", "0"))) * Decimal(
                str(details.get("quantity", 0))
            )
        elif event_type == "PaymentFailed":
            metrics.cancelled_orders += 1

        product_id = details.get("product_id")
        raw_quantity = details.get("quantity", 0)
        quantity = raw_quantity if isinstance(raw_quantity, int) and raw_quantity > 0 else 0

        if isinstance(product_id, str) and product_id:
            stats = session.get(ProductStockStats, product_id)
            if stats is None:
                stats = ProductStockStats(
                    product_id=product_id,
                    orders_count=0,
                    units_ordered=0,
                    units_reserved=0,
                    units_released=0,
                    rejected_orders=0,
                    confirmed_orders=0,
                    cancelled_orders=0,
                )
                session.add(stats)
                session.flush()

            if event_type == "OrderCreated":
                stats.orders_count += 1
                stats.units_ordered += quantity
            elif event_type == "StockReserved":
                stats.units_reserved += quantity
            elif event_type == "StockReleased":
                stats.units_released += quantity
            elif event_type == "StockRejected":
                stats.rejected_orders += 1
            elif event_type == "PaymentSucceeded":
                stats.confirmed_orders += 1
            elif event_type == "PaymentFailed":
                stats.cancelled_orders += 1

    return True


def publish_stockout_alert(alert_event: dict[str, object]) -> None:
    """Publish a StockoutPredicted event to the stockout-alerts topic."""
    topic = os.getenv("KAFKA_ALERTS_TOPIC", "stockout-alerts")
    producer = Producer(
        {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")}
    )
    key = str(alert_event.get("payload", {}).get("next_stockout_product") or alert_event["event_id"])
    producer.produce(
        topic,
        key=key,
        value=json.dumps(alert_event),
    )
    if producer.flush(timeout=10):
        raise RuntimeError("Timed out while publishing the stockout alert event")


def maybe_trigger_stockout_alert(
    event: dict[str, object],
    *,
    session_factory: sessionmaker[Session] = SessionLocal,
    publisher=publish_stockout_alert,
    predictor_fn=generate_stockout_prediction,
) -> dict[str, object] | None:
    """Trigger an automatic stockout prediction when stock crosses the threshold."""
    event_type = event.get("event_type")
    if event_type not in {"StockReserved", "StockRejected"}:
        return None

    payload = event.get("payload")
    details = payload if isinstance(payload, dict) else event
    product_id = details.get("product_id")
    if not isinstance(product_id, str) or not product_id:
        return None

    threshold = get_alert_threshold()
    should_predict = event_type == "StockRejected"
    if not should_predict:
        with session_factory() as session:
            item = session.scalar(
                select(InventoryItem).where(InventoryItem.product_id == product_id)
            )
            if item is not None and item.available_quantity <= threshold:
                should_predict = True

    if not should_predict:
        return None

    prediction = predictor_fn(
        trigger_type="event",
        refresh=False,
        cooldown_seconds=_get_alert_cooldown_seconds(),
        session_factory=session_factory,
    )
    if prediction.get("cached"):
        return None

    alert_event: dict[str, object] = {
        "event_id": str(uuid4()),
        "event_type": "StockoutPredicted",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "order_id": event.get("order_id"),
        "payload": {
            "prediction_id": prediction["prediction_id"],
            "trigger_product_id": product_id,
            "next_stockout_product": prediction["next_stockout_product"],
            "risk_level": prediction["risk_level"],
            "summary": prediction["summary"],
            "recommended_action": prediction["recommended_action"],
            "source": prediction["source"],
            "model_name": prediction["model_name"],
        },
    }
    print(
        "[STOCKOUT ALERT] "
        f"next={prediction['next_stockout_product']} "
        f"risk={prediction['risk_level']} "
        f"source={prediction['source']} | {prediction['summary']}"
    )
    try:
        publisher(alert_event)
    except Exception as error:
        print(f"Warning: could not publish StockoutPredicted event to Kafka: {error}")

    return alert_event


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-messages", type=int)
    parser.add_argument("--offset-reset", choices=("earliest", "latest"), default="earliest")
    parser.add_argument(
        "--disable-alerts",
        action="store_true",
        help="Skip event-driven LLM stockout prediction alerts.",
    )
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
                if not args.disable_alerts:
                    maybe_trigger_stockout_alert(event)
            if args.max_messages is not None and processed_count >= args.max_messages:
                break
    except KeyboardInterrupt:
        print("Stopping analytics consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
