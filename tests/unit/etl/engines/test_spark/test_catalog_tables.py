"""Spark reads and writes a catalog table by its name, in a real local session."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from loom.core.model.redaction import Dsn, Secret
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source import TableSourceSpec
from loom.etl.engines.spark._schema import SparkPhysicalTable
from loom.etl.runner import ETLRunner
from loom.etl.runner._engines import EtlEngines
from loom.etl.storage import CatalogConnection, CatalogLocation, StorageConfig

_ORDERS = "default.loom_catalog_orders"
_SALES_ROUTE = {"tables": {"sales": {"ref": _ORDERS}}}


@pytest.fixture
def catalog_orders(spark: SparkSession, tmp_path: Path) -> Iterator[str]:
    """The external Delta table ``default.loom_catalog_orders``, holding ids 1 and 2."""
    location = tmp_path / "orders"
    spark.createDataFrame([(1,), (2,)], "id INT").write.format("delta").save(str(location))
    spark.sql(f"CREATE TABLE {_ORDERS} USING DELTA LOCATION '{location}'")
    yield _ORDERS
    spark.sql(f"DROP TABLE IF EXISTS {_ORDERS}")


def _sales_rows(runner: ETLRunner) -> int:
    """How many rows the runner's reader reads from the logical table ``sales``."""
    spec = TableSourceSpec(alias="s", table_ref=TableRef("sales"))
    return runner._executor._reader.read(spec, None).count()


def _table(spark: SparkSession, name: str) -> SparkPhysicalTable:
    return SparkPhysicalTable(spark, TableRef("raw.orders"), CatalogLocation(name))


class TestSparkCatalogTable:
    def test_a_catalog_table_is_opened_by_its_name(
        self, spark: SparkSession, catalog_orders: str
    ) -> None:
        assert _table(spark, catalog_orders).exists()

    def test_a_name_the_catalog_lacks_is_absent(self, spark: SparkSession) -> None:
        assert not _table(spark, "default.loom_absent_orders").exists()

    def test_a_write_is_saved_as_the_catalog_table(
        self, spark: SparkSession, catalog_orders: str
    ) -> None:
        rows = spark.createDataFrame([(3,)], "id INT")

        _table(spark, catalog_orders).save(rows.write.format("delta").mode("append"))

        assert sorted(row.id for row in spark.table(catalog_orders).collect()) == [1, 2, 3]


class TestSparkSessionEngine:
    def test_a_session_reads_an_unrouted_table_by_its_name_under_a_polars_config(
        self, spark: SparkSession, catalog_orders: str, etl_engines: EtlEngines
    ) -> None:
        unity = CatalogConnection(workspace=Dsn("https://dbc.example"), token=Secret("t"))
        config = StorageConfig(catalogs={"default": unity})
        reader, _ = etl_engines.load("spark").create_backends(config, spark)

        frame = reader.read(TableSourceSpec(alias="o", table_ref=TableRef(catalog_orders)), None)

        assert frame.count() == 2

    def test_from_dict_reads_a_route_as_a_spark_catalog_table(
        self, spark: SparkSession, catalog_orders: str
    ) -> None:
        runner = ETLRunner.from_dict(_SALES_ROUTE, spark=spark, environment="development")

        assert _sales_rows(runner) == 2

    def test_from_yaml_reads_a_route_as_a_spark_catalog_table(
        self, spark: SparkSession, catalog_orders: str, tmp_path: Path
    ) -> None:
        path = tmp_path / "loom.yaml"
        path.write_text(f"storage:\n  tables:\n    sales:\n      ref: {_ORDERS}\n")

        runner = ETLRunner.from_yaml(str(path), spark=spark, environment="development")

        assert _sales_rows(runner) == 2
