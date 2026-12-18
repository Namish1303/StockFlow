"""Hybrid stockout prediction: deterministic velocity metrics + LLM reasoning."""

import json
import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from sqlalchemy import desc, select
from sqlalchemy.orm import Session, sessionmaker

from app.analytics_service.llm_client import (
    LLMConfigurationError,
    LLMRequestError,
    ProductRiskAssessment,
    RiskLevel,
    StockoutLLMOutput,
    request_stockout_prediction,
)
from app.analytics_service.models import ProductStockStats, StockoutPrediction
from app.order_service.database import SessionLocal, initialize_database
from app.order_service.models import InventoryItem, Order


def _ensure_utc(value: datetime | None) -> datetime | None:
    """Normalize naive datetimes (e.g., from SQLite in tests) to UTC."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def get_alert_threshold() -> int:
    """Return the configured low-stock threshold."""
    raw = os.getenv("STOCKOUT_ALERT_THRESHOLD", "3")
    try:
        return max(0, int(raw))
    except ValueError:
        return 3


def build_product_metrics_snapshot(
    session: Session,
    *,
    now: datetime | None = None,
) -> list[dict[str, object]]:
    """Compute exact per-product inventory and demand velocity metrics."""
    current_time = _ensure_utc(now) or datetime.now(timezone.utc)
    cutoff_1h = current_time - timedelta(hours=1)
    cutoff_24h = current_time - timedelta(hours=24)

    inventory_rows = session.scalars(
        select(InventoryItem).order_by(InventoryItem.product_id)
    ).all()
    stats_rows = session.scalars(select(ProductStockStats)).all()
    recent_orders = session.scalars(
        select(Order).where(Order.created_at >= cutoff_24h)
    ).all()

    stats_by_product = {row.product_id: row for row in stats_rows}
    inventory_by_product = {row.product_id: row for row in inventory_rows}

    recent_1h_counts: dict[str, int] = {}
    recent_1h_units: dict[str, int] = {}
    recent_24h_counts: dict[str, int] = {}
    recent_24h_units: dict[str, int] = {}

    for order in recent_orders:
        created_at = _ensure_utc(order.created_at)
        if created_at is None:
            continue
        pid = order.product_id
        if created_at >= cutoff_24h:
            recent_24h_counts[pid] = recent_24h_counts.get(pid, 0) + 1
            recent_24h_units[pid] = recent_24h_units.get(pid, 0) + order.quantity
        if created_at >= cutoff_1h:
            recent_1h_counts[pid] = recent_1h_counts.get(pid, 0) + 1
            recent_1h_units[pid] = recent_1h_units.get(pid, 0) + order.quantity

    all_product_ids = sorted(set(inventory_by_product) | set(stats_by_product))
    snapshot: list[dict[str, object]] = []

    for product_id in all_product_ids:
        item = inventory_by_product.get(product_id)
        stats = stats_by_product.get(product_id)
        available_quantity = item.available_quantity if item is not None else 0
        orders_count = stats.orders_count if stats is not None else 0
        units_ordered = stats.units_ordered if stats is not None else 0
        units_reserved = stats.units_reserved if stats is not None else 0
        units_released = stats.units_released if stats is not None else 0
        rejected_orders = stats.rejected_orders if stats is not None else 0
        confirmed_orders = stats.confirmed_orders if stats is not None else 0
        cancelled_orders = stats.cancelled_orders if stats is not None else 0

        units_1h = recent_1h_units.get(product_id, 0)
        units_24h = recent_24h_units.get(product_id, 0)
        if units_1h > 0:
            burn_rate_per_hour = float(units_1h)
        elif units_24h > 0:
            burn_rate_per_hour = round(units_24h / 24.0, 2)
        else:
            burn_rate_per_hour = 0.0

        estimated_hours_remaining = (
            round(available_quantity / burn_rate_per_hour, 2)
            if burn_rate_per_hour > 0
            else None
        )
        avg_units_per_order = (
            round(units_ordered / orders_count, 2)
            if orders_count > 0 and units_ordered > 0
            else None
        )
        estimated_orders_remaining = (
            round(available_quantity / avg_units_per_order, 2)
            if avg_units_per_order and avg_units_per_order > 0
            else None
        )

        snapshot.append(
            {
                "product_id": product_id,
                "name": item.name if item is not None else "Unknown (not in inventory table)",
                "in_catalog": item is not None,
                "available_quantity": available_quantity,
                "orders_count": orders_count,
                "units_ordered": units_ordered,
                "units_reserved": units_reserved,
                "units_released": units_released,
                "net_reserved_units": max(0, units_reserved - units_released),
                "rejected_orders": rejected_orders,
                "confirmed_orders": confirmed_orders,
                "cancelled_orders": cancelled_orders,
                "recent_orders_1h": recent_1h_counts.get(product_id, 0),
                "recent_units_1h": units_1h,
                "recent_orders_24h": recent_24h_counts.get(product_id, 0),
                "recent_units_24h": units_24h,
                "burn_rate_per_hour": burn_rate_per_hour,
                "estimated_hours_remaining": estimated_hours_remaining,
                "estimated_orders_remaining": estimated_orders_remaining,
            }
        )

    return snapshot


def _classify_risk(row: dict[str, object], threshold: int) -> RiskLevel:
    """Assign a deterministic stockout risk level from pre-computed metrics."""
    available = int(row["available_quantity"])
    rejected = int(row["rejected_orders"])
    hours = row["estimated_hours_remaining"]
    if available <= 0 or rejected > 0:
        return "CRITICAL"
    if available <= threshold or (isinstance(hours, (int, float)) and hours <= 4.0):
        return "HIGH"
    if available <= max(threshold * 2, threshold + 3):
        return "MEDIUM"
    return "LOW"


def compute_deterministic_fallback(
    snapshot: list[dict[str, object]],
    *,
    threshold: int | None = None,
) -> StockoutLLMOutput:
    """Rank stockout risk deterministically when the LLM is unavailable."""
    if not snapshot:
        return StockoutLLMOutput(
            next_stockout_product=None,
            risk_level="NONE",
            summary="No inventory items found to evaluate.",
            recommended_action="Seed sample products before running predictions.",
            ranked_products=[],
        )

    limit = get_alert_threshold() if threshold is None else threshold

    def _sort_key(row: dict[str, object]) -> tuple[int, float, int, int]:
        available = int(row["available_quantity"])
        rejected = int(row["rejected_orders"])
        hours = row["estimated_hours_remaining"]
        hours_key = float(hours) if isinstance(hours, (int, float)) else float("inf")
        urgent_flag = 0 if (available <= 0 or rejected > 0) else 1
        return (urgent_flag, hours_key, available, -int(row["units_ordered"]))

    ordered_rows = sorted(snapshot, key=_sort_key)
    ranked: list[ProductRiskAssessment] = []
    for idx, row in enumerate(ordered_rows, start=1):
        risk = _classify_risk(row, limit)
        available = int(row["available_quantity"])
        rejected = int(row["rejected_orders"])
        burn_rate = float(row["burn_rate_per_hour"])
        hours = row["estimated_hours_remaining"]
        reason = (
            f"{available} units remaining, {rejected} rejected orders, "
            f"burn rate {burn_rate}/hr"
        )
        if hours is not None:
            reason += f", ~{hours}h until stockout"
        action = (
            f"Restock {row['product_id']} immediately."
            if risk in ("CRITICAL", "HIGH")
            else f"Monitor {row['product_id']} stock levels."
        )
        ranked.append(
            ProductRiskAssessment(
                product_id=str(row["product_id"]),
                risk_level=risk,
                rank=idx,
                reason=reason,
                recommended_action=action,
            )
        )

    top = ranked[0]
    return StockoutLLMOutput(
        next_stockout_product=top.product_id,
        risk_level=top.risk_level,
        summary=f"{top.product_id} has the highest stockout risk ({top.reason}).",
        recommended_action=top.recommended_action,
        ranked_products=ranked,
    )


def _format_stored_prediction(
    record: StockoutPrediction,
    *,
    cached: bool,
) -> dict[str, object]:
    """Deserialize a persisted StockoutPrediction row into the API response shape."""
    payload = json.loads(record.result_json)
    payload["cached"] = cached
    return payload


def generate_stockout_prediction(
    *,
    trigger_type: str = "api",
    refresh: bool = True,
    cooldown_seconds: int | None = None,
    session_factory: sessionmaker[Session] = SessionLocal,
    llm_caller=request_stockout_prediction,
    skip_init: bool = False,
) -> dict[str, object]:
    """Run hybrid metrics + LLM prediction, persist it, and return structured data."""
    if not skip_init and session_factory is SessionLocal:
        initialize_database()
    now = datetime.now(timezone.utc)

    with session_factory.begin() as session:
        if not refresh:
            query = select(StockoutPrediction).order_by(desc(StockoutPrediction.created_at))
            if trigger_type == "event":
                query = query.where(StockoutPrediction.trigger_type == "event")
            latest = session.scalar(query.limit(1))
            if latest is not None:
                latest_created = _ensure_utc(latest.created_at)
                window = cooldown_seconds if cooldown_seconds is not None else 60
                if latest_created is not None and (now - latest_created).total_seconds() < window:
                    return _format_stored_prediction(latest, cached=True)

        snapshot = build_product_metrics_snapshot(session, now=now)
        valid_ids = {str(item["product_id"]) for item in snapshot}

        fallback_reason: str | None = None
        model_name: str | None = None
        source = "llm"

        if not snapshot:
            output = compute_deterministic_fallback(snapshot)
            source = "deterministic_fallback"
            fallback_reason = "No products available in inventory."
        else:
            try:
                output, model_name = llm_caller(snapshot)
                if output.next_stockout_product not in valid_ids:
                    fallback_output = compute_deterministic_fallback(snapshot)
                    output.next_stockout_product = fallback_output.next_stockout_product
                    fallback_reason = (
                        "LLM returned an unknown product_id; substituted top ranked valid product."
                    )
            except (LLMConfigurationError, LLMRequestError) as error:
                output = compute_deterministic_fallback(snapshot)
                source = "deterministic_fallback"
                fallback_reason = str(error)

        prediction_id = f"PRED-{uuid4().hex[:12].upper()}"
        result_payload: dict[str, object] = {
            "prediction_id": prediction_id,
            "trigger_type": trigger_type,
            "next_stockout_product": output.next_stockout_product,
            "risk_level": output.risk_level,
            "summary": output.summary,
            "recommended_action": output.recommended_action,
            "ranked_products": [item.model_dump() for item in output.ranked_products],
            "metrics_snapshot": snapshot,
            "source": source,
            "model_name": model_name,
            "fallback_reason": fallback_reason,
            "generated_at": now.isoformat(),
            "cached": False,
        }

        record = StockoutPrediction(
            prediction_id=prediction_id,
            trigger_type=trigger_type,
            top_product_id=output.next_stockout_product,
            risk_level=output.risk_level,
            source=source,
            model_name=model_name,
            summary=output.summary,
            result_json=json.dumps(result_payload),
        )
        session.add(record)

    return result_payload
