"""
E-commerce Source Data Generator.

Generates synthetic customers, products, orders and order items.
Loads data into PostgreSQL using Psycopg 3.

Features:
- Deterministic data generation
- Referential integrity
- Temporal integrity between entities and transactions
- Idempotent inserts
- Transactional loading
"""

import os
import random

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import psycopg

from dotenv import load_dotenv
from faker import Faker


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")

SEED = 42

CUSTOMER_COUNT = 1000
PRODUCT_COUNT = 200
ORDER_COUNT = 5000

fake = Faker("en_IN")
fake.seed_instance(SEED)

rng = random.Random(SEED)


# ==========================================
# DATABASE CONFIGURATION
# ==========================================

DB_CONFIG = {
    "host": os.getenv("SOURCE_DB_HOST", "localhost"),
    "port": int(os.getenv("SOURCE_DB_PORT", "5433")),
    "dbname": os.getenv("SOURCE_DB_NAME", "commerce_source"),
    "user": os.getenv("DB_USER", "etl_user"),
    "password": os.getenv("SOURCE_DB_PASSWORD"),
}


# ==========================================
# VALIDATE CONFIGURATION
# ==========================================

def validate_configuration():
    if not (PROJECT_ROOT / ".env").exists():
        raise FileNotFoundError(
            ".env file not found in project root. Run repository setup first."
        )

    if not DB_CONFIG["password"]:
        raise ValueError("SOURCE_DB_PASSWORD missing from .env file.")


# ==========================================
# DATA GENERATION HELPERS
# ==========================================

def random_timestamp():
    now = datetime.now(timezone.utc)
    start = now - timedelta(days=365)

    seconds = rng.uniform(0, (now - start).total_seconds())
    return start + timedelta(seconds=seconds)


def generate_customers():
    cities = [
        ("Bengaluru", "Karnataka"),
        ("Mumbai", "Maharashtra"),
        ("Delhi", "Delhi"),
        ("Hyderabad", "Telangana"),
        ("Chennai", "Tamil Nadu"),
        ("Pune", "Maharashtra"),
        ("Jaipur", "Rajasthan"),
        ("Kolkata", "West Bengal"),
        ("Ahmedabad", "Gujarat"),
        ("Kochi", "Kerala"),
    ]

    rows = []

    for customer_id in range(1, CUSTOMER_COUNT + 1):
        first_name = fake.first_name()
        last_name = fake.last_name()
        city, state = rng.choice(cities)
        email = f"customer{customer_id}@example.com"
        created_at = random_timestamp()

        rows.append((
            customer_id,
            first_name,
            last_name,
            email,
            city,
            state,
            "India",
            created_at,
            created_at,
        ))

    return rows


def generate_products():
    categories = [
        "Electronics",
        "Fashion",
        "Home Appliances",
        "Books",
        "Sports",
        "Beauty",
        "Furniture",
        "Grocery",
    ]

    adjectives = [
        "Premium",
        "Classic",
        "Smart",
        "Professional",
        "Modern",
        "Essential",
        "Portable",
        "Advanced",
    ]

    product_types = [
        "Laptop",
        "Phone",
        "Headphones",
        "Watch",
        "Shoes",
        "Backpack",
        "Camera",
        "Keyboard",
        "Monitor",
        "Speaker",
    ]

    rows = []

    for product_id in range(1, PRODUCT_COUNT + 1):
        product_name = (
            f"{rng.choice(adjectives)} "
            f"{rng.choice(product_types)} "
            f"{product_id:03d}"
        )
        category = rng.choice(categories)
        price = Decimal(str(round(rng.uniform(199, 75000), 2)))
        is_active = rng.random() > 0.05
        created_at = random_timestamp()

        rows.append((
            product_id,
            product_name,
            category,
            price,
            is_active,
            created_at,
            created_at,
        ))

    return rows


def generate_orders():
    statuses = [
        "Pending",
        "Processing",
        "Shipped",
        "Delivered",
        "Cancelled",
    ]

    status_weights = [10, 15, 15, 50, 10]
    rows = []

    for order_id in range(1, ORDER_COUNT + 1):
        customer_id = rng.randint(1, CUSTOMER_COUNT)
        order_date = random_timestamp()
        status = rng.choices(statuses, weights=status_weights, k=1)[0]

        rows.append((
            order_id,
            customer_id,
            order_date,
            status,
            "INR",
            order_date,
            order_date,
        ))

    return rows


def generate_order_items(product_rows, order_rows):
    product_prices = {
        row[0]: row[3]
        for row in product_rows
    }

    rows = []
    order_item_id = 1

    for order in order_rows:
        order_id = order[0]
        order_date = order[2]
        item_count = rng.randint(2, 3)

        selected_products = rng.sample(
            list(product_prices.keys()),
            item_count,
        )

        for product_id in selected_products:
            quantity = rng.randint(1, 5)
            unit_price = product_prices[product_id]
            discount_rate = Decimal(str(rng.choice([0, 0.05, 0.10, 0.15])))
            discount_amount = (
                unit_price * quantity * discount_rate
            ).quantize(Decimal("0.01"))

            rows.append((
                order_item_id,
                order_id,
                product_id,
                quantity,
                unit_price,
                discount_amount,
                order_date,
                order_date,
            ))

            order_item_id += 1

    return rows


# ==========================================
# TEMPORAL INTEGRITY
# ==========================================

def first_transaction_by_customer(order_rows):
    """Return the earliest order timestamp for each customer."""
    first_transactions = {}

    for order in order_rows:
        customer_id = order[1]
        order_date = order[2]
        current = first_transactions.get(customer_id)

        if current is None or order_date < current:
            first_transactions[customer_id] = order_date

    return first_transactions


def first_transaction_by_product(order_item_rows, order_rows):
    """Return the earliest order timestamp for each purchased product."""
    order_dates = {
        order[0]: order[2]
        for order in order_rows
    }
    first_transactions = {}

    for item in order_item_rows:
        order_id = item[1]
        product_id = item[2]

        if order_id not in order_dates:
            raise ValueError(
                f"Generated order item {item[0]} references missing order {order_id}."
            )

        order_date = order_dates[order_id]
        current = first_transactions.get(product_id)

        if current is None or order_date < current:
            first_transactions[product_id] = order_date

    return first_transactions


def align_entity_creation_timestamps(
    rows,
    first_transactions,
    created_at_index,
    updated_at_index,
):
    """Set each referenced entity's creation time just before its first transaction.

    The one-microsecond offset preserves strict ordering at PostgreSQL's
    timestamp precision. Unreferenced entities retain their generated
    creation timestamp. The initial updated_at value remains equal to
    created_at because these generated entities have not yet been updated.
    """
    aligned_rows = []

    for row in rows:
        values = list(row)
        entity_id = values[0]
        first_transaction = first_transactions.get(entity_id)

        if first_transaction is not None:
            values[created_at_index] = (
                first_transaction - timedelta(microseconds=1)
            )

        values[updated_at_index] = values[created_at_index]
        aligned_rows.append(tuple(values))

    return aligned_rows


def validate_generated_temporal_integrity(
    customer_rows,
    product_rows,
    order_rows,
    order_item_rows,
):
    """Fail before database writes if generated entity timelines are invalid."""
    customer_created_at = {
        row[0]: row[7]
        for row in customer_rows
    }
    product_created_at = {
        row[0]: row[5]
        for row in product_rows
    }
    order_dates = {
        row[0]: row[2]
        for row in order_rows
    }

    for customer in customer_rows:
        if customer[8] < customer[7]:
            raise ValueError(
                f"Customer {customer[0]} has updated_at earlier than created_at."
            )

    for product in product_rows:
        if product[6] < product[5]:
            raise ValueError(
                f"Product {product[0]} has updated_at earlier than created_at."
            )

    for order in order_rows:
        customer_id = order[1]
        if customer_id not in customer_created_at:
            raise ValueError(
                f"Order {order[0]} references missing customer {customer_id}."
            )
        if customer_created_at[customer_id] > order[2]:
            raise ValueError(
                f"Customer {customer_id} was created after order {order[0]}."
            )

    for item in order_item_rows:
        order_id = item[1]
        product_id = item[2]

        if order_id not in order_dates:
            raise ValueError(
                f"Order item {item[0]} references missing order {order_id}."
            )
        if product_id not in product_created_at:
            raise ValueError(
                f"Order item {item[0]} references missing product {product_id}."
            )
        if product_created_at[product_id] > order_dates[order_id]:
            raise ValueError(
                f"Product {product_id} was created after order {order_id}."
            )


# ==========================================
# DATABASE INSERTION
# ==========================================

def load_source_data():
    print("Generating source data...")

    # Keep the original generation order. This preserves the seeded sequence
    # for customers, products, orders, order items, IDs and financial values.
    customers = generate_customers()
    products = generate_products()
    orders = generate_orders()
    order_items = generate_order_items(products, orders)

    # Align entity creation times after transactions are known. A customer or
    # product must exist before its earliest observed transaction.
    customers = align_entity_creation_timestamps(
        customers,
        first_transaction_by_customer(orders),
        created_at_index=7,
        updated_at_index=8,
    )
    products = align_entity_creation_timestamps(
        products,
        first_transaction_by_product(order_items, orders),
        created_at_index=5,
        updated_at_index=6,
    )

    # Validate all generated relationships and timelines before opening a
    # database connection, so invalid synthetic data is never inserted.
    validate_generated_temporal_integrity(
        customers,
        products,
        orders,
        order_items,
    )

    print(f"Customers generated: {len(customers)}")
    print(f"Products generated: {len(products)}")
    print(f"Orders generated: {len(orders)}")
    print(f"Order items generated: {len(order_items)}")
    print("Temporal integrity: PASS")

    print("\nConnecting to PostgreSQL...")

    with psycopg.connect(**DB_CONFIG) as connection:
        with connection.cursor() as cursor:
            # CUSTOMERS
            cursor.executemany(
                """
                INSERT INTO source.customers (
                    customer_id,
                    first_name,
                    last_name,
                    email,
                    city,
                    state,
                    country,
                    created_at,
                    updated_at
                )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s
                )
                ON CONFLICT (customer_id)
                DO NOTHING
                """,
                customers,
            )
            print("Customers loaded.")

            # PRODUCTS
            cursor.executemany(
                """
                INSERT INTO source.products (
                    product_id,
                    product_name,
                    category,
                    price,
                    is_active,
                    created_at,
                    updated_at
                )
                VALUES (
                    %s, %s, %s, %s,
                    %s, %s, %s
                )
                ON CONFLICT (product_id)
                DO NOTHING
                """,
                products,
            )
            print("Products loaded.")

            # ORDERS
            cursor.executemany(
                """
                INSERT INTO source.orders (
                    order_id,
                    customer_id,
                    order_date,
                    order_status,
                    currency,
                    created_at,
                    updated_at
                )
                VALUES (
                    %s, %s, %s, %s,
                    %s, %s, %s
                )
                ON CONFLICT (order_id)
                DO NOTHING
                """,
                orders,
            )
            print("Orders loaded.")

            # ORDER ITEMS
            cursor.executemany(
                """
                INSERT INTO source.order_items (
                    order_item_id,
                    order_id,
                    product_id,
                    quantity,
                    unit_price,
                    discount_amount,
                    created_at,
                    updated_at
                )
                VALUES (
                    %s, %s, %s, %s,
                    %s, %s, %s, %s
                )
                ON CONFLICT (order_item_id)
                DO NOTHING
                """,
                order_items,
            )
            print("Order items loaded.")

            # Verify database counts.
            print("\nDATABASE RECORD COUNTS")

            for table in (
                "customers",
                "products",
                "orders",
                "order_items",
            ):
                # The table names come from this fixed internal allowlist.
                cursor.execute(f"SELECT COUNT(*) FROM source.{table}")
                count = cursor.fetchone()[0]
                print(f"{table}: {count}")

    print("\nSource data generation completed successfully.")


# ==========================================
# MAIN
# ==========================================

if __name__ == "__main__":
    validate_configuration()
    load_source_data()
