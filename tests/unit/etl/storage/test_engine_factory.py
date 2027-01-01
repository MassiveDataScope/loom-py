"""Unit tests for backend factories and observability observer wiring."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

from tests.helpers.version_limited_extras import require_pyspark

require_pyspark()

from loom.core.config import ConfigError  # noqa: E402
from loom.core.connections import ClickHouseConnection  # noqa: E402
from loom.core.errors import InvalidUse  # noqa: E402
from loom.core.model.redaction import Dsn, RedactedMap, Secret  # noqa: E402
from loom.etl.engines.spark._temp import SparkTempIO  # noqa: E402
from loom.etl.event import ETLEvent, ETLKey  # noqa: E402
from loom.etl.lineage._config import LineageConfig  # noqa: E402
from loom.etl.ports._engines import ETLEngines  # noqa: E402
from loom.etl.storage._config import (  # noqa: E402
    CatalogConnection,
    StorageConfig,
    StorageDefaults,
    StorageEngine,
    TablePathConfig,
    TableRoute,
    TempConfig,
)
from tests.helpers.loggers import CapturedLog  # noqa: E402


def _path_defaults(root: str) -> StorageDefaults:
    return StorageDefaults(table_path=TablePathConfig(uri=Dsn(root)))


class TestETLEngineBackends:
    def test_engine_creates_backends_polars_path_defaults_returns_polars_types(
        self, tmp_path: Path, etl_engines: ETLEngines
    ) -> None:
        from loom.etl.engines._store_connectors import StoreConnectors
        from loom.etl.engines.polars._reader import PolarsSourceReader

        config = StorageConfig(defaults=_path_defaults(str(tmp_path / "test-lake")))
        reader, writer = etl_engines.load("polars").for_run(config).io()

        assert isinstance(reader, PolarsSourceReader)
        assert isinstance(writer, StoreConnectors)

    def test_the_polars_engine_builds_its_backends_whatever_session_is_given(
        self, tmp_path: Path, etl_engines: ETLEngines
    ) -> None:
        config = StorageConfig(defaults=_path_defaults(str(tmp_path / "test-lake")))

        reader, writer = etl_engines.load("polars").for_run(config, object()).io()

        assert (type(reader).__name__, type(writer).__name__) == (
            "PolarsSourceReader",
            "StoreConnectors",
        )

    def test_the_spark_engine_requires_a_session(self, etl_engines: ETLEngines) -> None:
        engine = etl_engines.load("spark")
        config = StorageConfig(engine="spark")

        with pytest.raises(InvalidUse) as error:
            engine.for_run(config)

        assert str(error.value) == (
            "A SparkSession is required for the Spark ETL engine. "
            "Pass spark=<session> to ETLRunner.from_yaml() or ETLRunner.from_config()."
        )

    def test_a_spark_config_without_a_session_is_refused(self) -> None:
        config = StorageConfig(engine="spark")

        with pytest.raises(InvalidUse) as error:
            config.run_engine(None)

        assert str(error.value) == (
            "A SparkSession is required when storage.engine='spark'. "
            "Pass spark=<session> to ETLRunner.from_yaml() or ETLRunner.from_config()."
        )

    def test_a_session_runs_the_spark_engine_whatever_the_config_declares(self) -> None:
        assert StorageConfig(engine="polars").run_engine(object()) is StorageEngine.SPARK

    def test_engine_creates_backends_polars_catalog_route_builds_backends(
        self, etl_engines: ETLEngines
    ) -> None:
        from loom.etl.engines._store_connectors import StoreConnectors
        from loom.etl.engines.polars._reader import PolarsSourceReader

        config = StorageConfig(
            catalogs={
                "unity": CatalogConnection(
                    workspace=Dsn("https://dbc.example"), token=Secret("token-123")
                ),
            },
            tables=(TableRoute(name="raw.orders", ref="raw.orders", catalog="unity"),),
        )
        reader, writer = etl_engines.load("polars").for_run(config).io()

        assert isinstance(reader, PolarsSourceReader)
        assert isinstance(writer, StoreConnectors)

    def test_engine_creates_backends_polars_mixed_routes_builds_backends(
        self, tmp_path: Path, etl_engines: ETLEngines
    ) -> None:
        from loom.etl.engines._store_connectors import StoreConnectors
        from loom.etl.engines.polars._reader import PolarsSourceReader

        config = StorageConfig(
            defaults=_path_defaults(str(tmp_path / "lake")),
            catalogs={
                "unity": CatalogConnection(
                    workspace=Dsn("https://dbc.example"), token=Secret("token-123")
                ),
            },
            tables=(
                TableRoute(
                    name="raw.path_orders",
                    path=TablePathConfig(uri=Dsn(str(tmp_path / "explicit" / "orders"))),
                ),
                TableRoute(name="raw.uc_orders", ref="raw.orders", catalog="unity"),
            ),
        )

        reader, writer = etl_engines.load("polars").for_run(config).io()
        assert isinstance(reader, PolarsSourceReader)
        assert isinstance(writer, StoreConnectors)

    def test_engine_creates_backends_polars_two_part_uc_ref_requires_catalog_key(
        self, etl_engines: ETLEngines
    ) -> None:
        config = StorageConfig(
            tables=(TableRoute(name="raw.orders", ref="raw.orders"),),
        )
        backends = etl_engines.load("polars").for_run(config)

        with pytest.raises(ConfigError, match="cannot place table"):
            backends.io()

    def test_engine_creates_backends_spark_catalog_route_builds_backends(
        self, etl_engines: ETLEngines
    ) -> None:
        from unittest.mock import MagicMock

        from loom.etl.engines.spark._reader import SparkSourceReader
        from loom.etl.engines.spark._writer import SparkTargetWriter

        spark = MagicMock()
        config = StorageConfig(
            engine="spark",
            catalogs={
                "unity": CatalogConnection(
                    workspace=Dsn("https://dbc.example"), token=Secret("token-123")
                ),
            },
            tables=(TableRoute(name="raw.orders", ref="raw.orders", catalog="unity"),),
        )
        reader, writer = etl_engines.load("spark").for_run(config, spark).io()
        assert isinstance(reader, SparkSourceReader)
        assert isinstance(writer, SparkTargetWriter)


class TestLineageWiring:
    # ---------------------------------------------------------------------------
    # lineage wiring
    # ---------------------------------------------------------------------------

    def test_lineage_writer_rejects_database_destination_for_polars_engine(
        self, etl_engines: ETLEngines
    ) -> None:
        lineage = LineageConfig(enabled=True, database="ops")
        config = StorageConfig(engine="polars")
        backends = etl_engines.load("polars").for_run(config)

        with pytest.raises(ConfigError, match="observability.lineage.database"):
            backends.lineage_writer(lineage)


class TestETLEngineClientExecutor:
    def test_engine_creates_client_executor_polars_with_clickhouse_url_returns_executor(
        self, etl_engines: ETLEngines
    ) -> None:
        from loom.etl.engines.polars.targets._clickhouse import ClickHouseClientExecutor

        config = StorageConfig(
            engine="polars",
            clickhouse=ClickHouseConnection(url=Dsn("clickhouse://user:pass@host:8123/db")),
        )
        executor = etl_engines.load("polars").for_run(config).client_executor()

        assert isinstance(executor, ClickHouseClientExecutor)

    def test_engine_creates_client_executor_polars_without_clickhouse_url_returns_none(
        self, etl_engines: ETLEngines
    ) -> None:
        config = StorageConfig(engine="polars")
        assert etl_engines.load("polars").for_run(config).client_executor() is None

    def test_engine_creates_client_executor_spark_returns_none(
        self, etl_engines: ETLEngines
    ) -> None:
        from unittest.mock import MagicMock

        spark = MagicMock()
        config = StorageConfig(
            engine="spark",
            clickhouse=ClickHouseConnection(url=Dsn("clickhouse://user:pass@host:8123/db")),
        )
        assert etl_engines.load("spark").for_run(config, spark).client_executor() is None


class TestETLEngineTempIO:
    def test_the_spark_engine_builds_the_spark_backend(self, etl_engines: ETLEngines) -> None:
        from unittest.mock import MagicMock

        config = StorageConfig(engine="spark")

        result = etl_engines.load("spark").for_run(config, MagicMock()).temp_io()

        assert isinstance(result, SparkTempIO)

    def test_the_spark_engine_warns_encryption_is_lost(
        self, caplog: pytest.LogCaptureFixture, etl_engines: ETLEngines
    ) -> None:
        from unittest.mock import MagicMock

        config = StorageConfig(
            engine="spark",
            temp=TempConfig(
                root=Dsn("s3://bucket/temps"),
                storage_options=RedactedMap({"aws_server_side_encryption": "aws:kms"}),
            ),
        )

        with caplog.at_level(logging.WARNING, logger="loom.etl.engines.spark.engine"):
            etl_engines.load("spark").for_run(config, MagicMock()).temp_io()

        [fields] = CapturedLog(caplog).named(ETLEvent.TEMP_ENCRYPTION_IGNORED)
        assert fields[ETLKey.OPTION_KEYS] == ["aws_server_side_encryption"]
