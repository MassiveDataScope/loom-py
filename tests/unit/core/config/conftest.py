"""Shared fixtures for config tests."""

from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _isolate_builtin_resolvers(clear_builtin_resolvers: None) -> None:
    """Unregister ``secrets`` and ``ssm`` around every config test."""


@pytest.fixture
def my_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MY_ENV", "super-secret")


@pytest.fixture
def malformed_placeholder_config(tmp_path: Path) -> Path:
    config = tmp_path / "malformed.yaml"
    config.write_text("secret: head-${TAILCANARY\n", encoding="utf-8")
    return config
