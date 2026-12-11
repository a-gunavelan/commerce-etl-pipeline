"""Reusable PostgreSQL connection manager."""

import logging
from contextlib import contextmanager

import psycopg

from etl.config.settings import get_database_config

logger = logging.getLogger(__name__)


@contextmanager
def get_db_connection(database: str):
    """Yield a PostgreSQL connection and always close it afterwards.

    Transaction commits/rollbacks are deliberately controlled by callers.
    """
    connection = None
    try:
        config = get_database_config(database)
        logger.info("Connecting to %s database.", database)
        connection = psycopg.connect(**config)
        logger.info("Successfully connected to %s database.", database)
        yield connection
    except Exception:
        logger.exception("Database operation failed: %s", database)
        raise
    finally:
        if connection is not None:
            connection.close()
            logger.info("Closed %s database connection.", database)
