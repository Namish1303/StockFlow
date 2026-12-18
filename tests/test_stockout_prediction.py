"""Unit tests for hybrid LLM stockout prediction, event tracking, and API routes."""

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import httpx
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import app.analytics_service.api as analytics_api
from app.analytics_service.consumer import (
    apply_analytics_event,
    maybe_trigger_stockout_alert,
)
from app.analytics_service.llm_client import (
    LLMConfigurationError,
    LLMRequestError,
    StockoutLLMOutput,
    request_stockout_prediction,
)
from app.analytics_service.models import (
    AnalyticsMetric,
    ProductStockStats,
    StockoutPrediction,
)
from app.analytics_service.predictor import (
    build_product_metrics_snapshot,
    generate_stockout_prediction,
)
from app.order_service.database import Base
from app.order_service.models import InventoryItem, Order


@pytest.fixture()
def test_session_factory():
    """Create an isolated in-memory SQLite database with all StockFlow tables."""
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    yield factory
    Base.metadata.drop_all(bind=engine)
    engine.dispose()


def _seed_sample_data(session_factory) -> None:
    now = datetime.now(timezone.utc)
    with session_factory.begin() as session:
        session.add_all(
            [
                InventoryItem(product_id="SHOE-001", name="Running shoe", available_quantity=10),
                InventoryItem(product_id="BOOK-001", name="Kafka guide", available_quantity=4),
                InventoryItem(product_id="BAG-001", name="Travel bag", available_quantity=2),
            ]
        )
        session.add_all(
            [
                Order(
                    order_id="ORD-1",
                    product_id="BAG-001",
                    quantity=2,
                    unit_price=Decimal("20.00"),
                    status="CONFIRMED",
                    created_at=now - timedelta(minutes=15),
                ),
                Order(
                    order_id="ORD-2",
                    product_id="BOOK-001",
                    quantity=1,
                    unit_price=Decimal("15.00"),
                    status="CONFIRMED",
                    created_at=now - timedelta(minutes=30),
                ),
            ]
        )


def test_apply_analytics_event_updates_product_stats_idempotently(test_session_factory) -> None:
    events = [
        {
            "event_id": "evt-1",
            "event_type": "OrderCreated",
            "order_id": "ORD-1",
            "payload": {"product_id": "BAG-001", "quantity": 2},
        },
        {
            "event_id": "evt-2",
            "event_type": "StockReserved",
            "order_id": "ORD-1",
            "payload": {"product_id": "BAG-001", "quantity": 2},
        },
        {
            "event_id": "evt-3",
            "event_type": "PaymentSucceeded",
            "order_id": "ORD-1",
            "payload": {"product_id": "BAG-001", "quantity": 2, "unit_price": "10.00"},
        },
        {
            "event_id": "evt-4",
            "event_type": "StockReleased",
            "order_id": "ORD-2",
            "payload": {"product_id": "BAG-001", "quantity": 1},
        },
        {
            "event_id": "evt-5",
            "event_type": "StockRejected",
            "order_id": "ORD-3",
            "payload": {"product_id": "BAG-001", "quantity": 5},
        },
    ]

    for event in events:
        assert apply_analytics_event(event, session_factory=test_session_factory, skip_init=True)

    # Replaying an already processed event must be a no-op.
    assert not apply_analytics_event(
        events[1], session_factory=test_session_factory, skip_init=True
    )

    with test_session_factory() as session:
        metrics = session.get(AnalyticsMetric, 1)
        assert metrics is not None
        assert metrics.total_orders == 1
        assert metrics.confirmed_orders == 1
        assert metrics.rejected_orders == 1
        assert metrics.sales_total == Decimal("20.00")

        stats = session.get(ProductStockStats, "BAG-001")
        assert stats is not None
        assert stats.orders_count == 1
        assert stats.units_ordered == 2
        assert stats.units_reserved == 2
        assert stats.units_released == 1
        assert stats.rejected_orders == 1
        assert stats.confirmed_orders == 1


def test_build_product_metrics_snapshot_computes_burn_rate(test_session_factory) -> None:
    _seed_sample_data(test_session_factory)
    apply_analytics_event(
        {
            "event_id": "evt-bag-order",
            "event_type": "OrderCreated",
            "order_id": "ORD-1",
            "payload": {"product_id": "BAG-001", "quantity": 2},
        },
        session_factory=test_session_factory,
        skip_init=True,
    )

    with test_session_factory() as session:
        snapshot = build_product_metrics_snapshot(session)

    by_id = {row["product_id"]: row for row in snapshot}
    assert by_id["BAG-001"]["available_quantity"] == 2
    assert by_id["BAG-001"]["recent_units_1h"] == 2
    assert by_id["BAG-001"]["burn_rate_per_hour"] == 2.0
    assert by_id["BAG-001"]["estimated_hours_remaining"] == 1.0
    assert by_id["SHOE-001"]["burn_rate_per_hour"] == 0.0
    assert by_id["SHOE-001"]["estimated_hours_remaining"] is None


def test_llm_client_parses_valid_json_and_strips_fences(monkeypatch) -> None:
    monkeypatch.setenv("LLM_BASE_URL", "https://api.groq.com/openai/v1")
    monkeypatch.setenv("LLM_API_KEY", "test-key-123")
    monkeypatch.setenv("LLM_MODEL", "llama-3.1-8b-instant")

    llm_json = {
        "next_stockout_product": "BAG-001",
        "risk_level": "HIGH",
        "summary": "BAG-001 has only 2 units left with burn rate 2.0/hr.",
        "recommended_action": "Restock BAG-001 immediately.",
        "ranked_products": [
            {
                "product_id": "BAG-001",
                "risk_level": "HIGH",
                "rank": 1,
                "reason": "2 units remaining, ~1h left",
                "recommended_action": "Order 20 units",
            }
        ],
    }

    def handler(_request: httpx.Request) -> httpx.Response:
        content = f"```json\n{json.dumps(llm_json)}\n```"
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": content}}]},
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    output, model_name = request_stockout_prediction(
        [{"product_id": "BAG-001", "available_quantity": 2}],
        http_client=client,
    )
    assert model_name == "llama-3.1-8b-instant"
    assert output.next_stockout_product == "BAG-001"
    assert output.risk_level == "HIGH"


def test_llm_client_requires_real_api_key(monkeypatch) -> None:
    monkeypatch.setenv("LLM_API_KEY", "your_free_api_key_here")
    with pytest.raises(LLMConfigurationError):
        request_stockout_prediction([{"product_id": "BAG-001"}])


def test_generate_stockout_prediction_uses_llm_and_persists(test_session_factory) -> None:
    _seed_sample_data(test_session_factory)

    def fake_llm(_snapshot):
        return (
            StockoutLLMOutput(
                next_stockout_product="BAG-001",
                risk_level="HIGH",
                summary="BAG-001 has only 2 units remaining and 1h estimated runway.",
                recommended_action="Reorder BAG-001 now.",
                ranked_products=[],
            ),
            "llama-3.1-8b-instant",
        )

    result = generate_stockout_prediction(
        trigger_type="api",
        refresh=True,
        session_factory=test_session_factory,
        llm_caller=fake_llm,
        skip_init=True,
    )
    assert result["source"] == "llm"
    assert result["next_stockout_product"] == "BAG-001"
    assert result["model_name"] == "llama-3.1-8b-instant"

    with test_session_factory() as session:
        saved = session.scalars(select(StockoutPrediction)).all()
        assert len(saved) == 1
        assert saved[0].top_product_id == "BAG-001"


def test_generate_stockout_prediction_falls_back_on_llm_error(test_session_factory) -> None:
    _seed_sample_data(test_session_factory)

    def failing_llm(_snapshot):
        raise LLMRequestError("Rate limit exceeded")

    result = generate_stockout_prediction(
        trigger_type="api",
        refresh=True,
        session_factory=test_session_factory,
        llm_caller=failing_llm,
        skip_init=True,
    )
    assert result["source"] == "deterministic_fallback"
    assert result["next_stockout_product"] == "BAG-001"
    assert "Rate limit exceeded" in str(result["fallback_reason"])


def test_generate_stockout_prediction_guards_unknown_product_id(test_session_factory) -> None:
    _seed_sample_data(test_session_factory)

    def hallucinating_llm(_snapshot):
        return (
            StockoutLLMOutput(
                next_stockout_product="FAKE-999",
                risk_level="HIGH",
                summary="Predicted unknown SKU.",
                recommended_action="Check catalog.",
                ranked_products=[],
            ),
            "test-model",
        )

    result = generate_stockout_prediction(
        trigger_type="api",
        refresh=True,
        session_factory=test_session_factory,
        llm_caller=hallucinating_llm,
        skip_init=True,
    )
    assert result["next_stockout_product"] == "BAG-001"
    assert "unknown product_id" in str(result["fallback_reason"])


def test_event_driven_alert_triggers_below_threshold_with_cooldown(
    test_session_factory, monkeypatch
) -> None:
    _seed_sample_data(test_session_factory)
    monkeypatch.setenv("STOCKOUT_ALERT_THRESHOLD", "3")
    monkeypatch.setenv("LLM_ALERT_COOLDOWN_SECONDS", "60")
    published: list[dict[str, object]] = []

    def fake_predictor(**kwargs):
        return generate_stockout_prediction(
            trigger_type=kwargs["trigger_type"],
            refresh=kwargs["refresh"],
            cooldown_seconds=kwargs["cooldown_seconds"],
            session_factory=kwargs["session_factory"],
            llm_caller=lambda _snap: (
                StockoutLLMOutput(
                    next_stockout_product="BAG-001",
                    risk_level="HIGH",
                    summary="BAG-001 is at 2 units.",
                    recommended_action="Restock BAG-001.",
                    ranked_products=[],
                ),
                "mock-model",
            ),
            skip_init=True,
        )

    # SHOE-001 has 10 units (> threshold 3), so no alert should fire.
    shoe_event = {
        "event_id": "evt-shoe",
        "event_type": "StockReserved",
        "order_id": "ORD-10",
        "payload": {"product_id": "SHOE-001", "quantity": 1},
    }
    assert (
        maybe_trigger_stockout_alert(
            shoe_event,
            session_factory=test_session_factory,
            publisher=published.append,
            predictor_fn=fake_predictor,
        )
        is None
    )

    # BAG-001 has 2 units (<= threshold 3), so an alert fires and publishes to Kafka.
    bag_event = {
        "event_id": "evt-bag",
        "event_type": "StockReserved",
        "order_id": "ORD-11",
        "payload": {"product_id": "BAG-001", "quantity": 1},
    }
    alert = maybe_trigger_stockout_alert(
        bag_event,
        session_factory=test_session_factory,
        publisher=published.append,
        predictor_fn=fake_predictor,
    )
    assert alert is not None
    assert alert["event_type"] == "StockoutPredicted"
    assert len(published) == 1

    # Immediate repeat within cooldown should be suppressed.
    second_alert = maybe_trigger_stockout_alert(
        bag_event,
        session_factory=test_session_factory,
        publisher=published.append,
        predictor_fn=fake_predictor,
    )
    assert second_alert is None
    assert len(published) == 1


def test_analytics_api_stockout_endpoints(test_session_factory, monkeypatch) -> None:
    _seed_sample_data(test_session_factory)
    monkeypatch.setattr(analytics_api, "SessionLocal", test_session_factory)
    monkeypatch.setattr(analytics_api, "initialize_database", lambda: None)

    def mocked_generate(*, trigger_type: str = "api", refresh: bool = True):
        return generate_stockout_prediction(
            trigger_type=trigger_type,
            refresh=refresh,
            session_factory=test_session_factory,
            llm_caller=lambda _snap: (
                StockoutLLMOutput(
                    next_stockout_product="BAG-001",
                    risk_level="HIGH",
                    summary="BAG-001 will run out next.",
                    recommended_action="Restock BAG-001.",
                    ranked_products=[],
                ),
                "groq-mock",
            ),
            skip_init=True,
        )

    monkeypatch.setattr(analytics_api, "generate_stockout_prediction", mocked_generate)

    route_paths = {route.path for route in analytics_api.app.routes}
    assert "/analytics" in route_paths
    assert "/analytics/stockout-prediction" in route_paths
    assert "/analytics/stockout-alerts" in route_paths

    pred_body = analytics_api.get_stockout_prediction(refresh=True)
    assert pred_body["next_stockout_product"] == "BAG-001"
    assert pred_body["source"] == "llm"

    alerts_body = analytics_api.get_stockout_alerts(limit=5)
    assert alerts_body["count"] == 1
    assert alerts_body["alerts"][0]["next_stockout_product"] == "BAG-001"
