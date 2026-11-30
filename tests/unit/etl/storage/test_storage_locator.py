"""Where StorageLocator places each logical table, read from the storage config."""

from __future__ import annotations

import pytest

from loom.core.config import ConfigError
from loom.core.model.redaction import Dsn, Secret
from loom.etl.declarative.expr._refs import TableRef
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
_SPARK, _POLARS = StorageEngine.SPARK, StorageEngine.POLARS
_CATALOGS = ("unity", "default")
_UNITY_OPTIONS = {
    "databricks_workspace_url": "https://dbc.example",
    "databricks_access_token": "token-123",
}


def _config(
    *routes: TableRoute,
    catalogs: tuple[str, ...] = (),
    root: TablePathConfig | None = None,
) -> StorageConfig:
    return StorageConfig(
        catalogs={key: CatalogConnection() for key in catalogs},
        defaults=StorageDefaults(table_path=root),
        tables=routes,
    )


def _spark(config: StorageConfig) -> StorageLocator:
    return StorageLocator.from_config(config, _SPARK)


def _polars(config: StorageConfig) -> StorageLocator:
    return StorageLocator.from_config(config, _POLARS)


class TestQualification:
    @pytest.mark.parametrize(
        ("engine", "ref", "catalog", "location"),
        [
            (_SPARK, "main.raw.orders", "", CatalogLocation("main.raw.orders")),
            (_SPARK, "raw.orders", "unity", CatalogLocation("unity.raw.orders")),
            (_SPARK, "raw.orders", "", CatalogLocation("raw.orders")),
            (_SPARK, "orders", "", CatalogLocation("orders")),
            (_POLARS, "main.raw.orders", "", PathLocation("uc://main.raw.orders")),
            (_POLARS, "raw.orders", "unity", PathLocation("uc://unity.raw.orders")),
            (_POLARS, "raw.orders", "", PathLocation("uc://default.raw.orders")),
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
        config = _config(TableRoute(name="sales", ref=ref, catalog=catalog), catalogs=_CATALOGS)

        locator = StorageLocator.from_config(config, engine)

        assert locator.locate_table(TableRef("sales")) == location

    def test_spark_reads_an_unrouted_table_by_its_own_name(self) -> None:
        locator = _spark(_config(catalogs=_CATALOGS))

        assert locator.locate_table(TableRef("raw.orders")) == CatalogLocation("raw.orders")

    @pytest.mark.parametrize(
        ("ref", "catalogs"),
        [
            pytest.param("raw.orders", ("unity",), id="two_part_without_default"),
            pytest.param("orders", _CATALOGS, id="one_part"),
        ],
    )
    def test_polars_refuses_a_route_with_no_catalog(
        self, ref: str, catalogs: tuple[str, ...]
    ) -> None:
        config = _config(TableRoute(name="sales", ref=ref), catalogs=catalogs)

        with pytest.raises(ConfigError, match="names no catalog"):
            _polars(config)


class TestPolarsUnityCatalog:
    def test_a_catalog_route_is_opened_through_unity_catalog_with_its_credentials(self) -> None:
        config = StorageConfig(
            catalogs={"unity": _UNITY},
            tables=(TableRoute(name="sales", ref="raw.orders", catalog="unity"),),
        )

        location = _polars(config).locate_table(TableRef("sales"))

        assert location == PathLocation(uri="uc://unity.raw.orders", storage_options=_UNITY_OPTIONS)

    def test_a_three_part_route_takes_the_credentials_of_its_first_part(self) -> None:
        config = StorageConfig(
            catalogs={"main": _UNITY}, tables=(TableRoute(name="sales", ref="main.raw.orders"),)
        )

        location = _polars(config).locate_table(TableRef("sales"))

        assert location == PathLocation(uri="uc://main.raw.orders", storage_options=_UNITY_OPTIONS)

    def test_an_unrouted_table_without_a_root_is_refused(self) -> None:
        with pytest.raises(ConfigError, match="No storage route configured for table 'raw.x'"):
            _polars(_config()).locate_table(TableRef("raw.x"))


class TestPathTables:
    def test_an_unrouted_table_lives_under_the_root_with_its_write_options(self) -> None:
        root = TablePathConfig(uri=Dsn("s3://lake/"), target_file_size=1024)

        location = _polars(_config(root=root)).locate_table(TableRef("raw.orders"))

        assert location == PathLocation(
            uri="s3://lake/raw/orders", write_options=DeltaWriteOptions(target_file_size=1024)
        )

    def test_a_route_wins_over_the_root(self) -> None:
        route = TableRoute(name="raw.orders", path=TablePathConfig(uri=Dsn("s3://raw/orders")))
        config = _config(route, root=TablePathConfig(uri=Dsn("s3://lake")))

        location = _spark(config).locate_table(TableRef("raw.orders"))

        assert location == PathLocation(uri="s3://raw/orders")

    def test_spark_places_an_unrouted_table_under_the_root_before_the_catalog(self) -> None:
        config = _config(catalogs=("default",), root=TablePathConfig(uri=Dsn("s3://lake")))

        location = _spark(config).locate_table(TableRef("raw.orders"))

        assert location == PathLocation(uri="s3://lake/raw/orders")

    def test_a_locator_under_a_root_places_every_table_there(self) -> None:
        locator = StorageLocator.under(TablePathConfig(uri=Dsn("/runs")))

        assert locator.locate_table(TableRef("pipeline_runs")) == PathLocation(
            uri="/runs/pipeline_runs"
        )


class TestSparkLineageDatabase:
    def test_a_lineage_table_keeps_its_name_whatever_the_routes_root_and_default(self) -> None:
        config = _config(
            TableRoute(name="ops.runs", path=TablePathConfig(uri=Dsn("s3://raw/runs"))),
            catalogs=_CATALOGS,
            root=TablePathConfig(uri=Dsn("s3://lake")),
        )

        location = StorageLocator.from_catalogs(config).locate_table(TableRef("ops.runs"))

        assert location == CatalogLocation(name="ops.runs")


class TestCredentialMasking:
    @pytest.mark.parametrize(
        "location",
        [
            pytest.param(CatalogLocation("main.raw.orders", _UNITY_OPTIONS), id="catalog"),
            pytest.param(PathLocation("uc://main.raw.orders", _UNITY_OPTIONS), id="path"),
        ],
    )
    def test_a_location_repr_hides_its_token(self, location: TableLocation) -> None:
        assert "token-123" not in repr(location)
