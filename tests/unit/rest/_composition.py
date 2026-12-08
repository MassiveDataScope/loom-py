"""Compose the FastAPI entry point from a configuration held in memory."""

from __future__ import annotations

from collections.abc import Mapping

from loom.core.config import ConfigContext

SQLITE_STORE: dict[str, object] = {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"}
"""An in-memory SQLite default store."""


def dynamodb_store(table: str) -> dict[str, object]:
    """A DynamoDB default store on a local endpoint, serving *table*."""
    return {
        "backend": "dynamodb",
        "region": "eu-west-1",
        "table": table,
        "url": "http://localhost:8000",
    }


def store_context(store: Mapping[str, object] | None = None, **sections: object) -> ConfigContext:
    """An application ``demo`` on the default store *store*, SQLite when ``None``."""
    return ConfigContext.from_dict(
        {
            "app": {"name": "demo"},
            "stores": {
                "default": dict(store or SQLITE_STORE),
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
            **sections,
        }
    )
