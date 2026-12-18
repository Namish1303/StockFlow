"""Read-only JSON metrics and hybrid LLM stockout prediction endpoints."""

import json
from contextlib import asynccontextmanager

from fastapi import FastAPI, Query
from sqlalchemy import desc, select

from app.analytics_service.models import AnalyticsMetric, StockoutPrediction
from app.analytics_service.predictor import generate_stockout_prediction
from app.order_service.database import SessionLocal, initialize_database


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Ensure analytics and prediction tables exist on startup."""
    initialize_database()
    yield


app = FastAPI(title="StockFlow Analytics API", lifespan=lifespan)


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


@app.get("/analytics/stockout-prediction")
def get_stockout_prediction(
    refresh: bool = Query(
        default=True,
        description="Set false to reuse a recent prediction within the 60s cache window.",
    ),
) -> dict[str, object]:
    """Predict which product is likely to run out of stock next."""
    return generate_stockout_prediction(trigger_type="api", refresh=refresh)


@app.get("/analytics/stockout-alerts")
def get_stockout_alerts(
    limit: int = Query(default=10, ge=1, le=100),
) -> dict[str, object]:
    """Return recent persisted stockout predictions and event-driven alerts."""
    with SessionLocal() as session:
        rows = session.scalars(
            select(StockoutPrediction)
            .order_by(desc(StockoutPrediction.created_at))
            .limit(limit)
        ).all()

    alerts = [json.loads(row.result_json) for row in rows]
    return {"count": len(alerts), "alerts": alerts}
