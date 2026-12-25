"""The routes of ``storage.tables`` that name a store."""

from __future__ import annotations

import re

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.errors import InvalidUse
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.maintenance._ops import DeclaredOps
from loom.etl.runner import ETLRunner
from loom.etl.storage import StorageConfig, StorageEngine, StorageLocator, TableRoute
from loom.etl.storage._routing import TableRouting
from loom.testing import make

from .conftest import UNRESOLVABLE_STORE, StoreConfigs

_STORED = make(TableRoute, name="shop.order", ref="", store="default")


class TestStoreRoute:
    def test_a_route_names_one_destination_only(self) -> None:
        config = make(
            StorageConfig, tables=(make(TableRoute, name="a", ref="s.a", store="default"),)
        )

        with pytest.raises(ConfigError, match="exactly one destination"):
            config.validate()

    def test_a_routed_table_has_no_delta_location(self) -> None:
        locator = StorageLocator.from_config(
            make(StorageConfig, tables=(_STORED,)), StorageEngine.POLARS
        )

        with pytest.raises(InvalidUse, match="routed to the store 'default'"):
            locator.locate_table(TableRef("shop.order"))

    def test_config_driven_maintenance_skips_a_routed_table(self) -> None:
        delta = make(TableRoute, name="shop.event", ref="main.shop.event", store="")

        specs = DeclaredOps(ops=()).specs_for((_STORED, delta), ())

        assert [spec.table_ref for spec in specs] == ["shop.event"]


class TestTableRouting:
    def test_reads_the_mapping_form_without_resolving_a_secret(
        self, installed: InstalledEntryPoints
    ) -> None:
        tables = {"shop.order": {"store": "default"}, "raw": {"path": {}}}
        config = ConfigContext.from_dict(
            {"stores": {"default": UNRESOLVABLE_STORE}, "storage": {"tables": tables}}
        )

        routing = TableRouting.from_config(config, installed)

        assert list(routing.stores) == ["shop.order"]

    def test_shares_one_object_between_the_tables_of_a_store(
        self, store_config: StoreConfigs, installed: InstalledEntryPoints
    ) -> None:
        url = "postgresql+asyncpg://reader@other/shop"
        context = store_config(other={"backend": "sqlalchemy", "url": url})
        routes = {"a": "default", "b": "default", "c": "other"}
        routing = TableRouting.from_routes(routes, context, installed)

        built = routing.built({"sqlalchemy": lambda spec: [spec.key]})

        assert (built["a"] is built["b"], built["a"] is built["c"]) == (True, False)

    def test_refuses_a_store_the_config_does_not_declare(
        self,
        store_config: StoreConfigs,
        installed: InstalledEntryPoints,
    ) -> None:
        with pytest.raises(ConfigError, match=re.escape("route 'order' needs stores.erp")):
            TableRouting.from_routes({"order": "erp"}, store_config(), installed)

    def test_a_runner_without_a_configuration_says_where_stores_comes_from(self) -> None:
        with pytest.raises(ConfigError, match="from_yaml"):
            ETLRunner.from_config(make(StorageConfig, tables=(_STORED,)))
