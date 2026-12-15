"""Phase 7A tests for the core order and inventory rules."""

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from sqlalchemy import text

from app.inventory_service.consumer import release_stock, reserve_stock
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
