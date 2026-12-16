"""Pydantic request and response models for the Order API."""

from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field


class OrderCreate(BaseModel):
    """Fields a client must send to create an order."""

    product_id: str = Field(min_length=1, max_length=100)
    quantity: int = Field(gt=0)
    payment_should_succeed: bool = True


class OrderRead(BaseModel):
    """The order representation returned by the API."""

    model_config = ConfigDict(from_attributes=True)

    order_id: str
    product_id: str
    quantity: int
    unit_price: Decimal
    status: str
    payment_should_succeed: bool
    created_at: datetime


class InventoryRead(BaseModel):
    """The inventory representation returned by the API."""

    model_config = ConfigDict(from_attributes=True)

    product_id: str
    name: str
    available_quantity: int
    unit_price: Decimal
