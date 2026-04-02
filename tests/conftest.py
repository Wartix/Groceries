# tests/conftest.py
"""
Shared pytest fixtures and configuration.
"""
from __future__ import annotations
import sys
import os
import sqlalchemy.util.langhelpers as lh
if hasattr(lh, "TypingOnly"):
    from sqlalchemy.sql.elements import SQLCoreOperations
    if hasattr(SQLCoreOperations, "__firstlineno__"):
        delattr(SQLCoreOperations, "__firstlineno__")
    if hasattr(SQLCoreOperations, "__static_attributes__"):
        delattr(SQLCoreOperations, "__static_attributes__")
import pytest

# Ensure project root on path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Set test env vars before any imports
os.environ.setdefault("DATABASE_URL", "postgresql://prixmin:prixmin@localhost:5432/prixmin_test")
os.environ.setdefault("REDIS_URL",    "redis://localhost:6379/15")
os.environ.setdefault("ENVIRONMENT",  "test")
os.environ.setdefault("LOG_LEVEL",    "WARNING")


@pytest.fixture(scope="session")
def settings():
    from config.settings import get_settings
    return get_settings()


@pytest.fixture
def mock_db():
    """In-memory database mock for unit tests that don't need real DB."""
    from unittest.mock import MagicMock
    db = MagicMock()
    db.__enter__ = MagicMock(return_value=db)
    db.__exit__ = MagicMock(return_value=False)
    return db
