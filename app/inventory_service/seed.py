"""Create the inventory table and insert sample products."""

from sqlalchemy import select, update

from app.inventory_service.catalog import SAMPLE_PRODUCTS
from app.order_service.database import SessionLocal, initialize_database
from app.order_service.models import InventoryItem, Order


def seed_inventory() -> None:
    """Create missing products and refresh catalog prices without changing stock."""
    initialize_database()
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
                existing.unit_price = product["unit_price"]
                print(
                    f"Kept {existing.product_id} with quantity "
                    f"{existing.available_quantity}; updated price to "
                    f"{existing.unit_price}"
                )
            session.execute(
                update(Order)
                .where(
                    Order.product_id == product["product_id"],
                    Order.unit_price == 0,
                )
                .values(unit_price=product["unit_price"])
            )


if __name__ == "__main__":
    seed_inventory()
