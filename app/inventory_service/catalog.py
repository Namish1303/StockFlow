"""Sample product catalog and locally configured prices."""

from decimal import Decimal


SAMPLE_PRODUCTS = [
    {
        "product_id": "SHOE-001",
        "name": "Running shoe",
        "available_quantity": 10,
        "unit_price": Decimal("2999.00"),
    },
    {
        "product_id": "BOOK-001",
        "name": "Kafka learning guide",
        "available_quantity": 5,
        "unit_price": Decimal("356.00"),
    },
    {
        "product_id": "BAG-001",
        "name": "Travel bag",
        "available_quantity": 2,
        "unit_price": Decimal("2049.00"),
    },
]
