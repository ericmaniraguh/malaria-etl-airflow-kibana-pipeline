"""
Unit tests for malaria_config.database_config
"""

import os
import sys
import pytest

# Make sure plugins/ is on the path
sys.path.append("/opt/airflow/plugins")

from malaria_config import database_config


def test_get_postgres_config_defaults(monkeypatch):
    """Test default values when env vars are not set"""
    for var in ["STAGING_DB_HOST", "STAGING_DB_NAME", "STAGING_DB_USER",
                "STAGING_DB_PASSWORD", "STAGING_DB_PORT"]:
        monkeypatch.delenv(var, raising=False)

    config = database_config.get_postgres_config()
    assert config["host"] == "localhost"
    assert config["database"] == "malaria_db"
    assert config["user"] == "postgres"
    assert config["password"] == "admin"
    assert config["port"] == 5432


def test_get_postgres_config_from_env(monkeypatch):
    """Test values come from env vars"""
    monkeypatch.setenv("STAGING_DB_HOST", "db-server")
    monkeypatch.setenv("STAGING_DB_NAME", "test_db")
    monkeypatch.setenv("STAGING_DB_USER", "test_user")
    monkeypatch.setenv("STAGING_DB_PASSWORD", "secret")
    monkeypatch.setenv("STAGING_DB_PORT", "6543")

    config = database_config.get_postgres_config()
    assert config["host"] == "db-server"
    assert config["database"] == "test_db"
    assert config["user"] == "test_user"
    assert config["password"] == "secret"
    assert config["port"] == 6543


def test_get_postgres_config_invalid_port(monkeypatch):
    """Test invalid port raises ValueError"""
    monkeypatch.setenv("STAGING_DB_PORT", "not_a_number")
    with pytest.raises(ValueError):
        database_config.get_postgres_config()
