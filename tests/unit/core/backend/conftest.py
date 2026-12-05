"""Fixtures for backend compiler tests."""

from collections.abc import Generator

import pytest

from loom.stores.sqlalchemy.schema import reset_registry


@pytest.fixture
def _clean_registry() -> Generator[None, None, None]:
    reset_registry()
    yield
    reset_registry()
