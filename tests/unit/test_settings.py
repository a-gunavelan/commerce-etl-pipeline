"""Unit tests for centralized database configuration."""

import pytest

from etl.config.settings import get_database_config


def test_source_database_config(monkeypatch):
    monkeypatch.setenv("SOURCE_DB_PASSWORD", "test-source-password")
    config = get_database_config("source")
    assert config["dbname"] == "commerce_source"
    assert config["port"] == 5433
    assert config["password"] == "test-source-password"


def test_warehouse_database_config(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_DB_PASSWORD", "test-warehouse-password")
    config = get_database_config("warehouse")
    assert config["dbname"] == "commerce_warehouse"
    assert config["port"] == 5434
    assert config["password"] == "test-warehouse-password"


def test_unsupported_database_is_rejected():
    with pytest.raises(ValueError, match="Unsupported database"):
        get_database_config("unknown")


def test_missing_password_is_rejected(monkeypatch):
    monkeypatch.delenv("SOURCE_DB_PASSWORD", raising=False)
    with pytest.raises(ValueError, match="Missing password"):
        get_database_config("source")
