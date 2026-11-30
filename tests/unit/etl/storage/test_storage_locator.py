"""Where StorageLocator places each logical table, read from the storage config."""

from __future__ import annotations

import pytest

from loom.core.config import ConfigError
from loom.core.errors import InvalidUse
from loom.core.model.redaction import Dsn, RedactedMap, Secret
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.lineage._config import LineageConfig
from loom.etl.storage import (
    CatalogConnection,
    CatalogLocation,
    DeltaWriteOptions,
    PathLocation,
    StorageConfig,
    StorageDefaults,
    StorageEngine,
    StorageLocator,
    TableLocation,
    TablePathConfig,
    TableRoute,
)

_UNITY = CatalogConnection(workspace=Dsn("https://dbc.example"), token=Secret("token-123"))
_UNITY_OPTIONS = RedactedMap(
    {"databricks_workspace_url": "https://dbc.example", "databricks_access_token": "token-123"}
)
_LAKE = TablePathConfig(uri=Dsn("s3://lake"))


def _config(
    *routes: TableRoute,
    engine: StorageEngine = StorageEngine.POLARS,
    catalogs: tuple[str, ...] = ("unity", "default"),
    root: TablePathConfig | None = None,
) -> StorageConfig:
    """A config whose every declared catalog has the ``_UNITY`` credentials."""
    return StorageConfig(
        engine=engine.value,
        catalogs=dict.fromkeys(catalogs, _UNITY),
        defaults=StorageDefaults(table_path=root),
        tables=routes,
    )


def _uc(name: str) -> PathLocation:
    return PathLocation(f"uc://{name}", _UNITY_OPTIONS)


class TestQualification:
    @pytest.mark.parametrize(
        ("engine", "ref", "catalog", "location"),
        [
            (StorageEngine.SPARK, "main.raw.orders", "", CatalogLocation("main.raw.orders")),
            (StorageEngine.SPARK, "raw.orders", "unity", CatalogLocation("unity.raw.orders")),
            (StorageEngine.SPARK, "raw.orders", "", CatalogLocation("raw.orders")),
            (StorageEngine.SPARK, "orders", "", CatalogLocation("orders")),
            (StorageEngine.POLARS, "unity.raw.orders", "", _uc("unity.raw.orders")),
            (StorageEngine.POLARS, "raw.orders", "unity", _uc("unity.raw.orders")),
            (StorageEngine.POLARS, "raw.orders", "", _uc("default.raw.orders")),
        ],
        ids=[
            "spark_three_part_as_is",
            "spark_two_part_gets_its_catalog",
            "spark_two_part_left_to_the_session_despite_default",
            "spark_one_part_left_to_the_session",
            "polars_three_part_as_is",
            "polars_two_part_gets_its_catalog",
            "polars_two_part_gets_default",
        ],
    )
    def test_a_catalog_route_is_named_by_its_engine_rule(
        self, engine: StorageEngine, ref: str, catalog: str, location: TableLocation
    ) -> None:
        config = _config(TableRoute(name="sales", ref=ref, catalog=catalog), engine=engine)

        locator = StorageLocator.from_config(config)

        assert locator.locate_table(TableRef("sales")) == location

    @pytest.mark.parametrize(
        ("engine", "location"),
        [
            pytest.param(StorageEngine.SPARK, CatalogLocation("raw.orders"), id="spark_by_name"),
            pytest.param(StorageEngine.POLARS, _uc("default.raw.orders"), id="polars_default"),
        ],
    )
    def test_an_unrouted_table_with_no_root_is_a_catalog_table(
        self, engine: StorageEngine, location: TableLocation
    ) -> None:
        locator = StorageLocator.from_config(_config(engine=engine))

        assert locator.locate_table(TableRef("raw.orders")) == location

    @pytest.mark.parametrize(
        ("routes", "ref", "match"),
        [
            pytest.param(
                (TableRoute(name="sales", ref="raw.orders"),),
                "sales",
                "cannot place table 'raw.orders'",
                id="two_part_route_without_catalog",
            ),
            pytest.param((), "raw.orders", "cannot place table", id="unrouted_two_part"),
            pytest.param(
                (TableRoute(name="sales", ref="main.raw.orders"),),
                "sales",
                "storage.catalogs.main must declare",
                id="three_part_route_of_an_undeclared_catalog",
            ),
        ],
    )
    def test_polars_refuses_a_catalog_table_without_a_declared_catalog(
        self, routes: tuple[TableRoute, ...], ref: str, match: str
    ) -> None:
        with pytest.raises(ConfigError, match=match):
            StorageLocator.from_config(_config(*routes, catalogs=("unity",))).locate_table(
                TableRef(ref)
            )


class TestPathTables:
    def test_an_unrouted_table_lives_under_the_root_with_its_write_options(self) -> None:
        root = TablePathConfig(uri=Dsn("s3://lake/"), target_file_size=1024)

        location = StorageLocator.from_config(_config(root=root)).locate_table(TableRef("raw.x"))

        assert location == PathLocation(
            uri="s3://lake/raw/x", write_options=DeltaWriteOptions(target_file_size=1024)
        )

    def test_a_route_wins_over_the_root(self) -> None:
        route = TableRoute(name="raw.orders", path=TablePathConfig(uri=Dsn("s3://raw/orders")))
        locator = StorageLocator.from_config(_config(route, root=_LAKE))

        assert locator.locate_table(TableRef("raw.orders")) == PathLocation(uri="s3://raw/orders")

    def test_spark_places_an_unrouted_table_under_the_root_before_the_catalog(self) -> None:
        locator = StorageLocator.from_config(_config(engine=StorageEngine.SPARK, root=_LAKE))

        assert locator.locate_table(TableRef("raw.x")) == PathLocation(uri="s3://lake/raw/x")

    def test_a_locator_under_a_root_places_every_table_there(self) -> None:
        locator = StorageLocator.under(TablePathConfig(uri=Dsn("/runs")))

        assert locator.locate_table(TableRef("runs")) == PathLocation(uri="/runs/runs")

    def test_a_path_reader_refuses_a_spark_catalog_table(self) -> None:
        locator = StorageLocator.from_config(_config(engine=StorageEngine.SPARK))

        with pytest.raises(InvalidUse, match="catalog table 'raw.orders'"):
            locator.locate_path(TableRef("raw.orders"))


class TestLineageDatabase:
    def test_a_lineage_table_keeps_its_name_whatever_the_routes_root_and_default(self) -> None:
        route = TableRoute(name="ops.runs", path=TablePathConfig(uri=Dsn("s3://raw/runs")))
        lineage = LineageConfig(enabled=True, database="ops")

        locator = lineage.locator(_config(route, root=_LAKE))

        assert locator.locate_table(TableRef("ops.runs")) == CatalogLocation("ops.runs")


def test_a_located_catalog_table_hides_its_token_in_repr() -> None:
    config = _config(TableRoute(name="sales", ref="raw.orders", catalog="unity"))

    location = StorageLocator.from_config(config).locate_table(TableRef("sales"))

    assert "token-123" not in repr(location)
