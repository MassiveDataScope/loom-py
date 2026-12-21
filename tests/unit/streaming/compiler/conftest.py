"""Shared fixtures for streaming compiler tests."""

from __future__ import annotations

from typing import Any, Protocol

import pytest

from loom.core.config import ConfigContext
from loom.streaming.nodes._table.config import TableSinkConfigs
from tests.helpers.persistence import catalog_of


class SinksAtSecrets(Protocol):
    def __call__(
        self, secrets: dict[str, str], sinks: dict[str, Any], stores: dict[str, Any] | None = None
    ) -> TableSinkConfigs: ...


@pytest.fixture
def sinks_at_secrets() -> SinksAtSecrets:
    """The sink configurations of a document whose ``secrets`` are ``value:`` secrets."""

    def build(
        secrets: dict[str, str], sinks: dict[str, Any], stores: dict[str, Any] | None = None
    ) -> TableSinkConfigs:
        ctx = ConfigContext.from_dict(
            {
                "secrets": {name: {"value": value} for name, value in secrets.items()},
                "stores": stores or {},
                "streaming": {"sinks": sinks},
            }
        )
        return TableSinkConfigs(ctx, catalog_of(ctx))

    return build
