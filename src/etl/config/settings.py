"""Centralized application and database configuration."""

import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(PROJECT_ROOT / ".env")


def get_database_config(database: str) -> dict:
    """Return psycopg connection arguments for source or warehouse."""
    if database == "source":
        config = {
            "host": os.getenv("SOURCE_DB_HOST", "localhost"),
            "port": int(os.getenv("SOURCE_DB_PORT", "5433")),
            "dbname": os.getenv("SOURCE_DB_NAME", "commerce_source"),
            "user": os.getenv("DB_USER", "etl_user"),
            "password": os.getenv("SOURCE_DB_PASSWORD"),
        }
    elif database == "warehouse":
        config = {
            "host": os.getenv("WAREHOUSE_DB_HOST", "localhost"),
            "port": int(os.getenv("WAREHOUSE_DB_PORT", "5434")),
            "dbname": os.getenv("WAREHOUSE_DB_NAME", "commerce_warehouse"),
            "user": os.getenv("DB_USER", "etl_user"),
            "password": os.getenv("WAREHOUSE_DB_PASSWORD"),
        }
    else:
        raise ValueError(f"Unsupported database: {database}")

    if not config["password"]:
        raise ValueError(f"Missing password for {database} database.")
    return config
