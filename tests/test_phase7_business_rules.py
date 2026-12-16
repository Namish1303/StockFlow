"""Phase 7A tests for the core order and inventory rules."""

from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from uuid import uuid4

import pytest
from fastapi import HTTPException
from sqlalchemy import text

from app.analytics_service.metrics import refresh_analytics_metrics
from app.analytics_service.models import AnalyticsMetric
from app.inventory_service.consumer import release_stock, reserve_stock
from app.order_service.main import create_order
from app.order_service.database import SessionLocal, initialize_database
from app.order_service.models import InventoryItem, Order
from app.order_service.schemas import OrderCreate
from app.payment_service.consumer import simulate_payment


@pytest.fixture()
def test_records():
    """Create unique database records and remove them after each test."""
    initialize_database()
    suffix = uuid4().hex[:10]
    product_id = f"TEST-{suffix}"
    order_id = f"ORD-TEST-{suffix}"
    event_ids = []
    with SessionLocal.begin() as session:
        session.add(InventoryItem(product_id=product_id, name="Test item", available_quantity=2))
        session.add(
            Order(
                order_id=order_id,
                product_id=product_id,
                quantity=1,
                status="PENDING",
                payment_should_succeed=False,
                unit_price=5,
            )
        )
    yield product_id, order_id, event_ids
    with SessionLocal.begin() as session:
        session.execute(
            text(
                "DELETE FROM payment_processed_events WHERE event_id LIKE 'test-%'"
            )
        )
        session.execute(
            text(
                "DELETE FROM inventory_processed_events WHERE event_id LIKE 'test-%'"
            )
        )
        session.execute(
            text(
                "DELETE FROM orders WHERE order_id LIKE 'ORD-TEST-%'"
            )
        )
        session.execute(
            text(
                "DELETE FROM inventory WHERE product_id LIKE 'TEST-%'"
            )
        )


def order_event(event_id: str, order_id: str, product_id: str, quantity: int = 1) -> dict[str, object]:
    return {
        "event_id": event_id,
        "event_type": "OrderCreated",
        "order_id": order_id,
        "payload": {
            "product_id": product_id,
            "quantity": quantity,
            "payment_should_succeed": False,
        },
    }


def test_invalid_quantity_is_rejected() -> None:
    with pytest.raises(ValueError):
        OrderCreate(product_id="SHOE-001", quantity=0)


def test_order_uses_catalog_price(test_records, monkeypatch) -> None:
    product_id, _, _ = test_records
    with SessionLocal.begin() as session:
        session.get(InventoryItem, product_id).unit_price = Decimal("19.99")

    monkeypatch.setattr("app.order_service.main.publish_order_created", lambda _order: None)
    order_id = None
    try:
        with SessionLocal() as session:
            order = create_order(
                OrderCreate(product_id=product_id, quantity=2),
                session,
            )
            order_id = order.order_id
            assert order.unit_price == Decimal("19.99")
    finally:
        if order_id is not None:
            with SessionLocal.begin() as session:
                session.execute(
                    text("DELETE FROM orders WHERE order_id = :order_id"),
                    {"order_id": order_id},
                )


def test_order_rejects_unpriced_catalog_item(test_records) -> None:
    product_id, _, _ = test_records
    with SessionLocal() as session:
        with pytest.raises(HTTPException) as error:
            create_order(OrderCreate(product_id=product_id, quantity=1), session)
    assert error.value.status_code == 422


def test_analytics_refresh_uses_only_persisted_orders() -> None:
    initialize_database()
    with SessionLocal.begin() as session:
        metrics = session.get(AnalyticsMetric, 1)
        if metrics is None:
            metrics = AnalyticsMetric(metric_id=1)
            session.add(metrics)
        metrics.sales_total = Decimal("25.00")
        metrics.total_orders = 1

        refreshed = refresh_analytics_metrics(session)
        orders = session.query(Order).all()
        confirmed_orders = [order for order in orders if order.status == "CONFIRMED"]
        expected_sales = sum(
            (order.unit_price * order.quantity for order in confirmed_orders),
            Decimal("0.00"),
        )

        assert refreshed.total_orders == len(orders)
        assert refreshed.sales_total == expected_sales


def test_duplicate_order_event_reserves_stock_once(test_records) -> None:
    product_id, order_id, _ = test_records
    event = order_event("test-duplicate-event", order_id, product_id)

    first_result = reserve_stock(event)
    second_result = reserve_stock(event)

    assert first_result is not None
    assert first_result["event_type"] == "StockReserved"
    assert second_result is None
    with SessionLocal() as session:
        assert session.get(InventoryItem, product_id).available_quantity == 1


def test_concurrent_reservations_cannot_oversell(test_records) -> None:
    product_id, order_id, _ = test_records
    with SessionLocal.begin() as session:
        session.get(InventoryItem, product_id).available_quantity = 1
    events = [
        order_event("test-concurrent-a", order_id, product_id),
        order_event("test-concurrent-b", order_id, product_id),
    ]
    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(reserve_stock, events))

    event_types = sorted(result["event_type"] for result in results if result)
    assert event_types == ["StockRejected", "StockReserved"]
    with SessionLocal() as session:
        assert session.get(InventoryItem, product_id).available_quantity == 0


def test_failed_payment_cancels_order_and_releases_stock(test_records) -> None:
    product_id, order_id, _ = test_records
    reserved = reserve_stock(order_event("test-payment-reserve", order_id, product_id))
    payment = simulate_payment(reserved)
    released = release_stock(payment)

    assert payment["event_type"] == "PaymentFailed"
    assert released["event_type"] == "StockReleased"
    with SessionLocal() as session:
        assert session.get(Order, order_id).status == "CANCELLED"
        assert session.get(InventoryItem, product_id).available_quantity == 2
