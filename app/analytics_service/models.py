"""Database models for event-driven business metrics."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import DateTime, Integer, Numeric, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.order_service.database import Base


class AnalyticsMetric(Base):
    """The current aggregate counters for the local dashboard API."""

    __tablename__ = "analytics_metrics"

    metric_id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    total_orders: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    confirmed_orders: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    rejected_orders: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    cancelled_orders: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    sales_total: Mapped[Decimal] = mapped_column(
        Numeric(12, 2), nullable=False, default=Decimal("0.00")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class ProcessedAnalyticsEvent(Base):
    """Event IDs already included in the aggregates."""

    __tablename__ = "analytics_processed_events"

    event_id: Mapped[str] = mapped_column(String(80), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(80), nullable=False)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
