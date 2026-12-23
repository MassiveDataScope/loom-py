"""Every reader of persistence configuration goes through the store catalog."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.model import BaseModel, ColumnField, Integer
from loom.core.stores.catalog import (
    DEFAULT_STORE,
    StoreCatalog,
    StoreKey,
)
from tests.helpers.composition import composition_project
from tests.helpers.persistence import catalog_of


class TestRetiredStoreSections:
    def test_the_composition_refuses_a_retired_section_in_memory_too(self) -> None:
        project = composition_project(
            ConfigContext.from_dict({"app": {"name": "x"}, "database": {"url": "sqlite://"}})
        )

        with pytest.raises(ConfigError, match="stores.default"):
            project.catalog.resolve_plugin(DEFAULT_STORE, default="none")

    def test_each_store_names_the_backend_composed_for_it(self) -> None:
        stores = {"default": {"backend": "none"}, "audit": {"backend": "sqlalchemy"}}
        project = composition_project(
            ConfigContext.from_dict({"app": {"name": "x"}, "stores": stores})
        )

        keys = (DEFAULT_STORE, StoreKey("audit"))

        backends = [project.catalog.resolve_plugin(key, default="mongo").name for key in keys]

        assert backends == ["none", "sqlalchemy"]

    def test_a_store_section_resolves_against_the_whole_configuration_without_its_backend(
        self,
    ) -> None:
        ctx = ConfigContext.from_dict(
            {
                "app": {"name": "orders"},
                "stores": {"default": {"backend": "sqlalchemy", "url": "sqlite:///${app.name}.db"}},
            }
        )

        settings = catalog_of(ctx).specs[DEFAULT_STORE].section()

        assert settings == {"url": "sqlite:///orders.db"}


def _catalog(stores: dict[str, Any]) -> StoreCatalog:
    return catalog_of(ConfigContext.from_dict({"stores": stores}))


class _ClickRecord(BaseModel):
    __tablename__ = "reader_click_records"
    __store__ = "events"
    id: int = ColumnField(Integer, primary_key=True)


_CLICKHOUSE = {"backend": "clickhouse", "url": "clickhouse://ch:8123/analytics"}


class TestS3Store:
    def test_an_s3_store_is_a_connection_only_kind_that_names_its_bucket(self) -> None:
        spec = _catalog({"raw": {"backend": "s3", "bucket": "shop-raw"}}).specs[StoreKey("raw")]

        assert (spec.backend, spec.capabilities.can_serve_models) == ("s3", False)
        assert spec.section() == {"bucket": "shop-raw"}

    @pytest.mark.parametrize(
        "section",
        [{}, {"bucket": "shop-raw", "prefix": "2026/"}],
        ids=["no-bucket", "another-key"],
    )
    def test_an_s3_store_takes_its_bucket_and_nothing_else(self, section: dict[str, Any]) -> None:
        with pytest.raises(ConfigError, match=r"stores\.raw is an s3 store, which takes 'bucket'"):
            _catalog({"raw": {"backend": "s3", **section}})


class TestClickHouseStoreReaders:
    def test_a_clickhouse_store_is_a_connection_only_kind_of_the_catalog(self) -> None:
        spec = _catalog({"events": _CLICKHOUSE}).specs[StoreKey("events")]

        assert (spec.backend, spec.capabilities.can_serve_models) == ("clickhouse", False)
        assert spec.section() == {"url": "clickhouse://ch:8123/analytics"}

    def test_an_unknown_kind_names_the_persistence_backends_and_the_connection_only_ones(
        self,
    ) -> None:
        with pytest.raises(ConfigError) as error:
            _catalog({"events": {"backend": "kafka"}})

        message = str(error.value)
        assert "Unknown store plugin 'kafka'. Registered store plugins:" in message
        assert "Connection-only stores: clickhouse, s3." in message

    def test_a_model_of_a_named_clickhouse_store_fails_at_composition(self) -> None:
        catalog = _catalog({"default": {"backend": "none"}, "events": _CLICKHOUSE})

        with pytest.raises(ConfigError, match="connection-only clickhouse store"):
            catalog.models_by_store([_ClickRecord])

    def test_a_clickhouse_default_store_fails_when_the_catalog_loads(self) -> None:
        with pytest.raises(ConfigError, match=r"stores\.default\.backend is 'clickhouse'"):
            _catalog({"default": _CLICKHOUSE})

    def test_a_clickhouse_default_store_is_not_composed_as_a_backend(self) -> None:
        project = composition_project(
            ConfigContext.from_dict({"app": {"name": "x"}, "stores": {"default": _CLICKHOUSE}})
        )

        with pytest.raises(ConfigError, match=r"stores\.default\.backend is 'clickhouse'"):
            project.catalog.resolve_plugin(DEFAULT_STORE, default="none")
