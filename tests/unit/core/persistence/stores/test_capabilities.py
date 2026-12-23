"""Store capabilities are asked of each store's backend on first read, once."""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.stores.catalog import (
    DEFAULT_STORE,
    StoreCapabilities,
    StoreKey,
)
from tests.helpers.persistence import catalog_of
from tests.helpers.store_plugins import AUDIT_WITHOUT_ITS_DRIVER, CUSTOM, LEGACY

_ALL = StoreCapabilities(can_serve_models=True, is_transactional=True)
_NOTHING = StoreCapabilities(can_serve_models=False, is_transactional=False)
_MODELS_ONLY = StoreCapabilities(can_serve_models=True, is_transactional=False)
_NO_ROLLBACK = StoreCapabilities(can_serve_models=True, is_transactional=False)


class TestBuiltinStoreCapabilities:
    @pytest.mark.parametrize(
        ("backend", "settings", "expected"),
        [
            ("sqlalchemy", {}, _ALL),
            ("dynamodb", {}, _MODELS_ONLY),
            ("none", {}, _NOTHING),
            (
                "mongo",
                {"url": "mongodb://localhost", "database": "test"},
                _NO_ROLLBACK,
            ),
            (
                "mongo",
                {"url": "mongodb://localhost", "database": "test", "transactions": True},
                _ALL,
            ),
        ],
    )
    def test_builtin_capabilities_follow_store_configuration(
        self, backend: str, settings: dict[str, Any], expected: StoreCapabilities
    ) -> None:
        spec = catalog_of(
            ConfigContext.from_dict({"stores": {"default": {"backend": backend, **settings}}})
        ).specs[DEFAULT_STORE]
        assert spec.capabilities == expected

    def test_clickhouse_has_fixed_connection_only_capabilities(self) -> None:
        spec = catalog_of(
            ConfigContext.from_dict({"stores": {"sink": {"backend": "clickhouse"}}})
        ).specs[StoreKey("sink")]
        assert spec.capabilities == _NOTHING

    def test_capabilities_are_immutable(self) -> None:
        capabilities = StoreCapabilities(can_serve_models=True, is_transactional=True)
        with pytest.raises(FrozenInstanceError):
            capabilities.is_transactional = False  # type: ignore[misc]

    def test_capabilities_take_keywords_only(self) -> None:
        with pytest.raises(TypeError):
            StoreCapabilities(True, True, True)  # type: ignore[misc]

    def test_mongo_capabilities_never_resolve_the_connection(self) -> None:
        ctx = ConfigContext.from_dict(
            {
                "stores": {
                    "default": {
                        "backend": "mongo",
                        "url": "${oc.env:LOOM_TEST_UNSET_MONGO_URL}",
                        "transactions": True,
                    }
                }
            }
        )
        assert catalog_of(ctx).specs[DEFAULT_STORE].capabilities == _ALL


class TestPluginStoreCapabilities:
    def test_loading_the_catalog_asks_no_plugin(self) -> None:
        ctx = ConfigContext.from_dict({"stores": {"default": {"backend": "audit"}}})

        catalog = catalog_of(ctx, AUDIT_WITHOUT_ITS_DRIVER)

        assert list(catalog.specs) == [DEFAULT_STORE]

    def test_plugin_capabilities_are_asked_once_per_store(self) -> None:
        ctx = ConfigContext.from_dict(
            {
                "stores": {
                    "default": {"backend": "custom", "transactional": True},
                    "other": {"backend": "custom"},
                }
            }
        )

        catalog = catalog_of(ctx, CUSTOM)

        default = catalog.specs[DEFAULT_STORE]
        assert default.capabilities == _ALL
        assert default.capabilities is default.capabilities
        assert catalog.specs[StoreKey("other")].capabilities == _NO_ROLLBACK

    def test_a_plugin_without_capabilities_fails_naming_backend_and_method(self) -> None:
        ctx = ConfigContext.from_dict({"stores": {"default": {"backend": "legacy"}}})
        spec = catalog_of(ctx, LEGACY).specs[DEFAULT_STORE]

        with pytest.raises(ConfigError, match=r"'legacy'.*required method 'capabilities'"):
            _ = spec.capabilities
