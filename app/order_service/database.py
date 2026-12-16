"""Database engine and session helpers for the order service."""

import os
from collections.abc import Generator

from sqlalchemy import create_engine, text
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker


DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg://stockflow:stockflow@localhost:5432/stockflow",
)


class Base(DeclarativeBase):
    """Base class for SQLAlchemy models."""


engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def get_db() -> Generator[Session, None, None]:
    """Provide one database session per API request."""
    with SessionLocal() as session:
        yield session


def initialize_database() -> None:
    """Create tables and migrate existing order and inventory columns."""
    Base.metadata.create_all(bind=engine)
    with engine.begin() as connection:
        connection.execute(
            text(
                "ALTER TABLE orders ADD COLUMN IF NOT EXISTS "
                "payment_should_succeed BOOLEAN NOT NULL DEFAULT TRUE"
            )
        )
        connection.execute(
            text(
                "ALTER TABLE orders ADD COLUMN IF NOT EXISTS "
                "unit_price NUMERIC(10, 2) NOT NULL DEFAULT 0"
            )
        )
        has_inventory_price = connection.execute(
            text(
                "SELECT EXISTS ("
                "SELECT 1 FROM information_schema.columns "
                "WHERE table_schema = current_schema() "
                "AND table_name = 'inventory' "
                "AND column_name = 'unit_price'"
                ")"
            )
        ).scalar_one()
        if not has_inventory_price:
            connection.execute(
                text(
                    "ALTER TABLE inventory ADD COLUMN unit_price "
                    "NUMERIC(10, 2) NOT NULL DEFAULT 0"
                )
            )
