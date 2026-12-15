"""FastAPI application for creating and reading retail orders."""

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer
from fastapi import Depends, FastAPI, HTTPException, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.order_service.database import get_db, initialize_database
from app.order_service.models import Order
from app.order_service.schemas import OrderCreate, OrderRead


def publish_order_created(order: Order) -> None:
    """Publish an order event after its database transaction has succeeded."""
    bootstrap_server = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_ORDERS_TOPIC", "orders")
    delivery_errors: list[str] = []

    def delivery_report(error: object, _message: object) -> None:
        if error is not None:
            delivery_errors.append(str(error))

    event = {
        "event_id": str(uuid4()),
        "event_type": "OrderCreated",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "order_id": order.order_id,
        "payload": {
            "product_id": order.product_id,
            "quantity": order.quantity,
            "unit_price": str(order.unit_price),
            "payment_should_succeed": order.payment_should_succeed,
        },
    }

    try:
        producer = Producer({"bootstrap.servers": bootstrap_server})
        producer.produce(
            topic,
            key=order.order_id,
            value=json.dumps(event),
            callback=delivery_report,
        )
        remaining_messages = producer.flush(timeout=10)
    except Exception as error:
        raise RuntimeError(
            f"Kafka publish failed at {bootstrap_server}: {error}"
        ) from error

    if delivery_errors or remaining_messages:
        detail = delivery_errors[0] if delivery_errors else "message delivery timed out"
        raise RuntimeError(detail)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Create the initial table when the API starts."""
    initialize_database()
    yield


app = FastAPI(title="StockFlow Order API", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, str]:
    """Simple endpoint used to confirm that the API process is running."""
    return {"status": "ok"}


@app.post("/orders", response_model=OrderRead, status_code=status.HTTP_201_CREATED)
def create_order(order_data: OrderCreate, db: Session = Depends(get_db)) -> Order:
    """Save an order, then publish its OrderCreated event."""
    order = Order(
        order_id=f"ORD-{uuid4().hex[:12].upper()}",
        product_id=order_data.product_id,
        quantity=order_data.quantity,
        unit_price=order_data.unit_price,
        status="PENDING",
        payment_should_succeed=order_data.payment_should_succeed,
    )
    db.add(order)
    db.commit()
    db.refresh(order)

    try:
        publish_order_created(order)
    except RuntimeError as error:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=(
                "Order was saved as PENDING, but its Kafka event could not be "
                f"published: {error}"
            ),
        ) from error

    return order


@app.get("/orders/{order_id}", response_model=OrderRead)
def get_order(order_id: str, db: Session = Depends(get_db)) -> Order:
    """Return one order or a 404 response."""
    order = db.scalar(select(Order).where(Order.order_id == order_id))
    if order is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")
    return order
