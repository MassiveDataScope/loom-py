"""Fixtures of the recipe tests."""

import pytest


@pytest.fixture(autouse=True)
def loom_test_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run every test in the ``test`` environment instead of ``production``."""
    monkeypatch.setenv("LOOM_ENV", "test")
