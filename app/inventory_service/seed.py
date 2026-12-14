"""Create the inventory table and insert sample products."""

from sqlalchemy import select

from app.order_service.database import Base, SessionLocal, engine
from app.order_service.models import InventoryItem


SAMPLE_PRODUCTS = [
    {"product_id": "SHOE-001", "name": "Running shoe", "available_quantity": 10},
    {"product_id": "BOOK-001", "name": "Kafka learning guide", "available_quantity": 5},
    {"product_id": "BAG-001", "name": "Travel bag", "available_quantity": 2},
]


def seed_inventory() -> None:
    """Create missing sample products without changing existing stock."""
    Base.metadata.create_all(bind=engine)
    with SessionLocal.begin() as session:
        for product in SAMPLE_PRODUCTS:
            existing = session.scalar(
                select(InventoryItem).where(
                    InventoryItem.product_id == product["product_id"]
                )
            )
            if existing is None:
                session.add(InventoryItem(**product))
                print(f"Added {product['product_id']} with quantity {product['available_quantity']}")
            else:
                print(
                    f"Kept {existing.product_id} with quantity "
                    f"{existing.available_quantity}"
                )


if __name__ == "__main__":
    seed_inventory()
