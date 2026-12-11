"""Integration tests; both PostgreSQL containers must be running."""

from etl.database.connection import get_db_connection


def test_source_database_connection():
    with get_db_connection("source") as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database()")
            assert cursor.fetchone()[0] == "commerce_source"


def test_warehouse_database_connection():
    with get_db_connection("warehouse") as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_database()")
            assert cursor.fetchone()[0] == "commerce_warehouse"
