"""Read-only JSON metrics endpoint."""

from fastapi import FastAPI
from sqlalchemy import select

from app.analytics_service.models import AnalyticsMetric
from app.order_service.database import SessionLocal, initialize_database


app = FastAPI(title="StockFlow Analytics API")


@app.on_event("startup")
def startup() -> None:
    initialize_database()


@app.get("/analytics")
def get_analytics() -> dict[str, object]:
    """Return the latest aggregate metrics."""
    with SessionLocal() as session:
        metrics = session.scalar(select(AnalyticsMetric).where(AnalyticsMetric.metric_id == 1))
        if metrics is None:
            return {
                "total_orders": 0,
                "confirmed_orders": 0,
                "rejected_orders": 0,
                "cancelled_orders": 0,
                "sales_total": "0.00",
            }
        return {
            "total_orders": metrics.total_orders,
            "confirmed_orders": metrics.confirmed_orders,
            "rejected_orders": metrics.rejected_orders,
            "cancelled_orders": metrics.cancelled_orders,
            "sales_total": str(metrics.sales_total),
        }
