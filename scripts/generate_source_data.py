"""
E-commerce Source Data Generator.

Generates synthetic customers, products, orders and order items.
Loads data into PostgreSQL using Psycopg 3.

Features:
- Deterministic data generation
- Referential integrity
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

    if not DB_CONFIG["password"]:
        raise ValueError(
            "SOURCE_DB_PASSWORD missing from .env file."
        )

    if not (PROJECT_ROOT / ".env").exists():
        raise FileNotFoundError(
            ".env file not found in project root."
        )


# ==========================================
# DATA GENERATION HELPERS
# ==========================================

def random_timestamp():

    now = datetime.now(timezone.utc)

    start = now - timedelta(days=365)

    seconds = rng.uniform(
        0,
        (now - start).total_seconds()
    )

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

        email = (
            f"customer{customer_id}@example.com"
        )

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
            created_at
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

        price = Decimal(
            str(round(rng.uniform(199, 75000), 2))
        )

        is_active = rng.random() > 0.05

        created_at = random_timestamp()

        rows.append((
            product_id,
            product_name,
            category,
            price,
            is_active,
            created_at,
            created_at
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

    status_weights = [
        10,
        15,
        15,
        50,
        10,
    ]

    rows = []

    for order_id in range(1, ORDER_COUNT + 1):

        customer_id = rng.randint(
            1,
            CUSTOMER_COUNT
        )

        order_date = random_timestamp()

        status = rng.choices(
            statuses,
            weights=status_weights,
            k=1
        )[0]

        rows.append((
            order_id,
            customer_id,
            order_date,
            status,
            "INR",
            order_date,
            order_date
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
            item_count
        )

        for product_id in selected_products:

            quantity = rng.randint(1, 5)

            unit_price = product_prices[product_id]

            discount_rate = Decimal(
                str(rng.choice([
                    0,
                    0.05,
                    0.10,
                    0.15
                ]))
            )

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
                order_date
            ))

            order_item_id += 1

    return rows


# ==========================================
# DATABASE INSERTION
# ==========================================

def load_source_data():

    print("Generating source data...")

    customers = generate_customers()

    products = generate_products()

    orders = generate_orders()

    order_items = generate_order_items(
        products,
        orders
    )

    print(f"Customers generated: {len(customers)}")

    print(f"Products generated: {len(products)}")

    print(f"Orders generated: {len(orders)}")

    print(f"Order items generated: {len(order_items)}")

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
                customers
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
                products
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
                orders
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
                order_items
            )

            print("Order items loaded.")

            # Verify database counts
            print("\nDATABASE RECORD COUNTS")

            for table in [
                "customers",
                "products",
                "orders",
                "order_items"
            ]:

                cursor.execute(
                    f"SELECT COUNT(*) FROM source.{table}"
                )

                count = cursor.fetchone()[0]

                print(f"{table}: {count}")

    print("\nSource data generation completed successfully.")


# ==========================================
# MAIN
# ==========================================

if __name__ == "__main__":

    validate_configuration()

    load_source_data()