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
from loom.etl.runner._wiring import make_backends, resolve_engine
from loom.etl.storage import CatalogConnection, CatalogLocation, StorageConfig

_ORDERS = "default.loom_catalog_orders"
_UNROUTED_TWO_PART = {"tables": {"sales": {"ref": "raw.orders"}}}


@pytest.fixture
def catalog_orders(spark: SparkSession, tmp_path: Path) -> Iterator[str]:
    """The external Delta table ``default.loom_catalog_orders``, holding ids 1 and 2."""
    location = tmp_path / "orders"
    spark.createDataFrame([(1,), (2,)], "id INT").write.format("delta").save(str(location))
    spark.sql(f"CREATE TABLE {_ORDERS} USING DELTA LOCATION '{location}'")
    yield _ORDERS
    spark.sql(f"DROP TABLE IF EXISTS {_ORDERS}")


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
        self, spark: SparkSession, catalog_orders: str
    ) -> None:
        unity = CatalogConnection(workspace=Dsn("https://dbc.example"), token=Secret("t"))
        config = StorageConfig(catalogs={"default": unity})
        reader, _ = make_backends(config, resolve_engine(config, spark), spark)

        frame = reader.read(TableSourceSpec(alias="o", table_ref=TableRef(catalog_orders)), None)

        assert frame.count() == 2

    def test_from_dict_validates_a_session_config_as_spark(self, spark: SparkSession) -> None:
        runner = ETLRunner.from_dict(_UNROUTED_TWO_PART, spark=spark, environment="development")

        assert runner is not None

    def test_from_yaml_validates_a_session_config_as_spark(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        path = tmp_path / "loom.yaml"
        path.write_text("storage:\n  tables:\n    sales:\n      ref: raw.orders\n")

        runner = ETLRunner.from_yaml(str(path), spark=spark, environment="development")

        assert runner is not None
