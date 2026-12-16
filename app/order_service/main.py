"""FastAPI application for creating and reading retail orders."""

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer
from fastapi import Depends, FastAPI, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.order_service.database import get_db, initialize_database
from app.order_service.models import InventoryItem, Order
from app.order_service.schemas import InventoryRead, OrderCreate, OrderRead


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
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
    ],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health() -> dict[str, str]:
    """Simple endpoint used to confirm that the API process is running."""
    return {"status": "ok"}


@app.get("/orders", response_model=list[OrderRead])
def list_orders(
    status_filter: str | None = None,
    search: str | None = None,
    limit: int = 100,
    db: Session = Depends(get_db),
) -> list[Order]:
    """List recent orders with optional status and text filters."""
    limit = max(1, min(limit, 500))
    query = select(Order)
    if status_filter:
        query = query.where(Order.status == status_filter.upper())
    if search:
        pattern = f"%{search.strip()}%"
        query = query.where(
            (Order.order_id.ilike(pattern)) | (Order.product_id.ilike(pattern))
        )
    query = query.order_by(Order.created_at.desc()).limit(limit)
    return list(db.scalars(query).all())


@app.get("/inventory", response_model=list[InventoryRead])
def list_inventory(
    search: str | None = None,
    db: Session = Depends(get_db),
) -> list[InventoryItem]:
    """Return the current inventory snapshot."""
    query = select(InventoryItem).order_by(InventoryItem.product_id)
    if search:
        pattern = f"%{search.strip()}%"
        query = query.where(
            (InventoryItem.product_id.ilike(pattern))
            | (InventoryItem.name.ilike(pattern))
        )
    return list(db.scalars(query).all())


@app.get("/payments")
def list_payments(
    status_filter: str | None = None,
    db: Session = Depends(get_db),
) -> list[dict[str, object]]:
    """Return simulated payment outcomes derived from order records."""
    query = select(Order).order_by(Order.created_at.desc())
    payments: list[dict[str, object]] = []
    for order in db.scalars(query).all():
        if order.status == "CONFIRMED":
            payment_status = "SUCCESS"
        elif order.status == "CANCELLED":
            payment_status = "FAILED"
        else:
            payment_status = "PENDING"
        if status_filter and payment_status != status_filter.upper():
            continue
        payments.append(
            {
                "payment_id": f"PAY-{order.order_id}",
                "order_id": order.order_id,
                "product_id": order.product_id,
                "amount": str(order.unit_price * order.quantity),
                "status": payment_status,
                "simulated": True,
                "created_at": order.created_at,
            }
        )
    return payments


@app.post("/orders", response_model=OrderRead, status_code=status.HTTP_201_CREATED)
def create_order(order_data: OrderCreate, db: Session = Depends(get_db)) -> Order:
    """Price an order from the catalog, save it, then publish its event."""
    product = db.get(InventoryItem, order_data.product_id)
    if product is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Product {order_data.product_id} was not found in inventory",
        )
    if product.unit_price <= 0:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Product {order_data.product_id} does not have a catalog price",
        )
    order = Order(
        order_id=f"ORD-{uuid4().hex[:12].upper()}",
        product_id=order_data.product_id,
        quantity=order_data.quantity,
        unit_price=product.unit_price,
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
