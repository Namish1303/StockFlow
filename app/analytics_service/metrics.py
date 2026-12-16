"""Rebuild analytics aggregates from the canonical order records."""

from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.analytics_service.models import AnalyticsMetric
from app.order_service.models import Order


def refresh_analytics_metrics(session: Session) -> AnalyticsMetric:
    """Recalculate all dashboard metrics from persisted orders."""
    orders = session.scalars(select(Order)).all()
    metrics = session.get(AnalyticsMetric, 1)
    if metrics is None:
        metrics = AnalyticsMetric(metric_id=1)
        session.add(metrics)

    metrics.total_orders = len(orders)
    metrics.confirmed_orders = sum(order.status == "CONFIRMED" for order in orders)
    metrics.rejected_orders = sum(order.status == "REJECTED" for order in orders)
    metrics.cancelled_orders = sum(order.status == "CANCELLED" for order in orders)
    metrics.sales_total = sum(
        (
            order.unit_price * order.quantity
            for order in orders
            if order.status == "CONFIRMED"
        ),
        Decimal("0.00"),
    )
    return metrics
