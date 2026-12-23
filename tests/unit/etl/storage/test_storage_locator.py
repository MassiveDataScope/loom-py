"""Where StorageLocator places each logical table, read from the storage config."""

from __future__ import annotations

import re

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
    UnplacedTableError,
)

_UNROUTED_ADVICE = "add a storage.tables entry, set storage.defaults.table_path"
_LAKE = TablePathConfig(uri=Dsn("s3://lake"))


def _connection(catalog: str) -> CatalogConnection:
    """Credentials only *catalog* has: ``https://<catalog>.example`` and ``token-<catalog>``."""
    return CatalogConnection(
        workspace=Dsn(f"https://{catalog}.example"), token=Secret(f"token-{catalog}")
    )


def _config(
    *routes: TableRoute,
    catalogs: tuple[str, ...] = ("unity", "default"),
    root: TablePathConfig | None = None,
) -> StorageConfig:
    """A config whose every declared catalog has its own :func:`_connection`."""
    return StorageConfig(
        catalogs={catalog: _connection(catalog) for catalog in catalogs},
        defaults=StorageDefaults(table_path=root),
        tables=routes,
    )


def _uc(name: str) -> PathLocation:
    """The Polars location of catalog table *name*, with the credentials of its catalog."""
    catalog = name.split(".")[0]
    options = {
        "databricks_workspace_url": f"https://{catalog}.example",
        "databricks_access_token": f"token-{catalog}",
    }
    return PathLocation(f"uc://{name}", RedactedMap(options))


class TestQualification:
    @pytest.mark.parametrize(
        ("engine", "ref", "catalog", "location"),
        [
            (StorageEngine.SPARK, "main.raw.orders", "", CatalogLocation("main.raw.orders")),
            (StorageEngine.SPARK, "raw.orders", "unity", CatalogLocation("unity.raw.orders")),
            (StorageEngine.SPARK, "raw.orders", "", CatalogLocation("raw.orders")),
            (StorageEngine.POLARS, "unity.raw.orders", "", _uc("unity.raw.orders")),
            (StorageEngine.POLARS, "unity.raw.orders", "unity", _uc("unity.raw.orders")),
            (StorageEngine.POLARS, "raw.orders", "unity", _uc("unity.raw.orders")),
            (StorageEngine.POLARS, "raw.orders", "", _uc("default.raw.orders")),
        ],
        ids=[
            "spark_three_part_as_is",
            "spark_two_part_gets_its_catalog",
            "spark_two_part_left_to_the_session_despite_default",
            "polars_three_part_as_is",
            "polars_three_part_with_its_own_catalog",
            "polars_two_part_gets_its_catalog",
            "polars_two_part_gets_default",
        ],
    )
    def test_a_catalog_route_is_named_by_its_engine_rule(
        self, engine: StorageEngine, ref: str, catalog: str, location: TableLocation
    ) -> None:
        config = _config(TableRoute(name="sales", ref=ref, catalog=catalog))

        locator = StorageLocator.from_config(config, engine)

        assert locator.locate_table(TableRef("sales")) == location

    @pytest.mark.parametrize(
        ("engine", "ref", "location"),
        [
            (StorageEngine.SPARK, "raw.orders", CatalogLocation("raw.orders")),
            (StorageEngine.SPARK, "orders", CatalogLocation("orders")),
            (StorageEngine.POLARS, "raw.orders", _uc("default.raw.orders")),
            (StorageEngine.POLARS, "unity.raw.orders", _uc("unity.raw.orders")),
        ],
        ids=[
            "spark_two_part_by_name",
            "spark_one_part_by_name",
            "polars_two_part_under_default",
            "polars_three_part_in_its_catalog",
        ],
    )
    def test_an_unrouted_table_with_no_root_is_its_catalog_table(
        self, engine: StorageEngine, ref: str, location: TableLocation
    ) -> None:
        locator = StorageLocator.from_config(_config(), engine)

        assert locator.locate_table(TableRef(ref)) == location

    @pytest.mark.parametrize(
        ("ref", "advice"),
        [
            pytest.param(
                "raw.orders",
                "set the route's catalog or declare storage.catalogs.default",
                id="route_without_catalog",
            ),
            pytest.param(
                "main.raw.orders",
                "set the route's catalog or declare storage.catalogs.main",
                id="route_of_an_undeclared_catalog",
            ),
        ],
    )
    def test_polars_refuses_a_route_it_cannot_place_with_its_fix(
        self, ref: str, advice: str
    ) -> None:
        config = _config(TableRoute(name="sales", ref=ref), catalogs=("unity",))

        with pytest.raises(UnplacedTableError, match=re.escape(advice)):
            StorageLocator.from_config(config, StorageEngine.POLARS)

    @pytest.mark.parametrize(
        "ref",
        ["raw.orders", "orders", "main.raw.orders"],
        ids=["two_part", "one_part", "of_an_undeclared_catalog"],
    )
    def test_polars_refuses_an_unrouted_table_it_cannot_place_with_its_fix(self, ref: str) -> None:
        locator = StorageLocator.from_config(_config(catalogs=("unity",)), StorageEngine.POLARS)
        table = TableRef(ref)

        with pytest.raises(UnplacedTableError, match=re.escape(_UNROUTED_ADVICE)):
            locator.locate_table(table)

    def test_a_route_refusal_does_not_suggest_a_default_root(self) -> None:
        config = _config(TableRoute(name="sales", ref="raw.orders"), catalogs=())

        with pytest.raises(UnplacedTableError) as refused:
            StorageLocator.from_config(config, StorageEngine.POLARS)

        assert "table_path" not in str(refused.value)

    def test_polars_refuses_a_declared_catalog_without_credentials(self) -> None:
        config = StorageConfig(
            catalogs={"unity": CatalogConnection()},
            tables=(TableRoute(name="sales", ref="raw.orders", catalog="unity"),),
        )

        with pytest.raises(ConfigError, match="storage.catalogs.unity must declare"):
            StorageLocator.from_config(config, StorageEngine.POLARS)

    def test_a_located_catalog_table_hides_its_token_in_repr(self) -> None:
        config = _config(TableRoute(name="sales", ref="raw.orders", catalog="unity"))
        locator = StorageLocator.from_config(config, StorageEngine.POLARS)

        assert "token-unity" not in repr(locator.locate_table(TableRef("sales")))


class TestPathTables:
    def test_an_unrouted_table_lives_under_the_root_with_its_write_options(self) -> None:
        root = TablePathConfig(uri=Dsn("s3://lake/"), target_file_size=1024)
        locator = StorageLocator.from_config(_config(root=root), StorageEngine.POLARS)

        assert locator.locate_table(TableRef("raw.x")) == PathLocation(
            uri="s3://lake/raw/x", write_options=DeltaWriteOptions(target_file_size=1024)
        )

    def test_a_route_wins_over_the_root(self) -> None:
        route = TableRoute(name="raw.orders", path=TablePathConfig(uri=Dsn("s3://raw/orders")))
        locator = StorageLocator.from_config(_config(route, root=_LAKE), StorageEngine.POLARS)

        assert locator.locate_table(TableRef("raw.orders")) == PathLocation(uri="s3://raw/orders")

    def test_spark_places_an_unrouted_table_under_the_root_before_the_catalog(self) -> None:
        locator = StorageLocator.from_config(_config(root=_LAKE), StorageEngine.SPARK)

        assert locator.locate_table(TableRef("raw.x")) == PathLocation(uri="s3://lake/raw/x")

    def test_a_path_reader_refuses_a_spark_catalog_table(self) -> None:
        locator = StorageLocator.from_config(_config(), StorageEngine.SPARK)

        with pytest.raises(InvalidUse, match="catalog table 'raw.orders'"):
            locator.locate_path(TableRef("raw.orders"))


class TestFixedAfterBuild:
    def test_a_built_locator_keeps_the_credentials_it_was_built_with(self) -> None:
        config = _config(catalogs=("default",))
        locator = StorageLocator.from_config(config, StorageEngine.POLARS)

        config.catalogs["default"] = _connection("other")

        assert locator.locate_table(TableRef("raw.orders")) == _uc("default.raw.orders")

    def test_write_options_ignore_changes_to_nested_input_lists(self) -> None:
        tags = ["orders"]
        options = DeltaWriteOptions(commit={"custom_metadata": {"tags": tags}})

        tags.append("input")

        assert options.commit_properties().custom_metadata == {"tags": ["orders"]}

    def test_write_options_ignore_changes_to_nested_lists_they_hand_out(self) -> None:
        options = DeltaWriteOptions(commit={"custom_metadata": {"tags": ["orders"]}})

        options.commit_properties().custom_metadata["tags"].append("handed_out")

        assert options.commit_properties().custom_metadata == {"tags": ["orders"]}


class TestLineageLocator:
    def test_a_spark_lineage_table_keeps_its_name_whatever_the_routes_root_and_default(
        self,
    ) -> None:
        route = TableRoute(name="ops.runs", path=TablePathConfig(uri=Dsn("s3://raw/runs")))
        lineage = LineageConfig(enabled=True, database="ops")

        locator = lineage.locator(_config(route, root=_LAKE), StorageEngine.SPARK)

        assert locator.locate_table(TableRef("ops.runs")) == CatalogLocation("ops.runs")

    def test_polars_refuses_a_lineage_database(self) -> None:
        lineage = LineageConfig(enabled=True, database="ops")
        config = _config()

        with pytest.raises(ConfigError, match="observability.lineage.database"):
            lineage.locator(config, StorageEngine.POLARS)

    def test_a_lineage_root_places_every_lineage_table_there(self) -> None:
        lineage = LineageConfig(enabled=True, root=Dsn("/runs"))

        locator = lineage.locator(_config(root=_LAKE), StorageEngine.POLARS)

        assert locator.locate_table(TableRef("runs")) == PathLocation(uri="/runs/runs")
