"""Unit tests for backend factories and observability observer wiring."""

from __future__ import annotations

import importlib
import logging
from datetime import UTC, datetime
from pathlib import Path

import pytest

from tests.helpers.version_limited_extras import require_pyspark

require_pyspark()

from loom.core.config import ConfigError  # noqa: E402
from loom.core.connections import ClickHouseConnection  # noqa: E402
from loom.core.errors import InvalidUse  # noqa: E402
from loom.core.model.redaction import Dsn, RedactedMap, Secret  # noqa: E402
from loom.etl.checkpoint._io._polars import _PolarsCheckpointIO  # noqa: E402
from loom.etl.checkpoint._io._spark import _SparkCheckpointIO  # noqa: E402
from loom.etl.engines.spark.engine import SparkEtlEngine  # noqa: E402
from loom.etl.event import EtlEvent, EtlKey  # noqa: E402
from loom.etl.lineage._config import LineageConfig  # noqa: E402
from loom.etl.lineage._records import EventName, PipelineRunRecord, RunStatus  # noqa: E402
from loom.etl.runner._engines import EtlEngines  # noqa: E402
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


class _DummyTargetWriter:
    def __init__(self) -> None:
        self.build_lineage_frame_calls: list[list[object]] = []
        self.append_calls: list[tuple[object, object, object]] = []

    def build_lineage_frame(self, records: list[object], /) -> object:
        self.build_lineage_frame_calls.append(records)
        return {"rows": records}

    def append(self, frame: object, table_ref: object, params_instance: object, /) -> None:
        self.append_calls.append((frame, table_ref, params_instance))


class TestEtlEngineBackends:
    def test_engine_creates_backends_polars_path_defaults_returns_polars_types(
        self, tmp_path: Path, etl_engines: EtlEngines
    ) -> None:
        from loom.etl.engines.polars import PolarsSourceReader, PolarsTargetWriter

        config = StorageConfig(defaults=_path_defaults(str(tmp_path / "test-lake")))
        reader, writer = etl_engines.load("polars").for_run(config).io()

        assert isinstance(reader, PolarsSourceReader)
        assert isinstance(writer, PolarsTargetWriter)

    def test_the_polars_engine_builds_its_backends_whatever_session_is_given(
        self, tmp_path: Path, etl_engines: EtlEngines
    ) -> None:
        config = StorageConfig(defaults=_path_defaults(str(tmp_path / "test-lake")))

        reader, writer = etl_engines.load("polars").for_run(config, object()).io()

        assert (type(reader).__name__, type(writer).__name__) == (
            "PolarsSourceReader",
            "PolarsTargetWriter",
        )

    def test_the_spark_engine_requires_a_session(self, etl_engines: EtlEngines) -> None:
        with pytest.raises(InvalidUse) as error:
            etl_engines.load("spark").for_run(StorageConfig(engine="spark"))

        assert str(error.value) == (
            "A SparkSession is required for the Spark ETL engine. "
            "Pass spark=<session> to ETLRunner.from_yaml() or ETLRunner.from_config()."
        )

    def test_a_spark_config_without_a_session_is_refused(self) -> None:
        with pytest.raises(InvalidUse) as error:
            StorageConfig(engine="spark").run_engine(None)

        assert str(error.value) == (
            "A SparkSession is required when storage.engine='spark'. "
            "Pass spark=<session> to ETLRunner.from_yaml() or ETLRunner.from_config()."
        )

    def test_a_session_runs_the_spark_engine_whatever_the_config_declares(self) -> None:
        assert StorageConfig(engine="polars").run_engine(object()) is StorageEngine.SPARK

    def test_engine_creates_backends_polars_catalog_route_builds_backends(
        self, etl_engines: EtlEngines
    ) -> None:
        from loom.etl.engines.polars import PolarsSourceReader, PolarsTargetWriter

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
        assert isinstance(writer, PolarsTargetWriter)

    def test_engine_creates_backends_polars_mixed_routes_builds_backends(
        self, tmp_path: Path, etl_engines: EtlEngines
    ) -> None:
        from loom.etl.engines.polars import PolarsSourceReader, PolarsTargetWriter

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
        assert isinstance(writer, PolarsTargetWriter)

    def test_engine_creates_backends_polars_two_part_uc_ref_requires_catalog_key(
        self, etl_engines: EtlEngines
    ) -> None:
        config = StorageConfig(
            tables=(TableRoute(name="raw.orders", ref="raw.orders"),),
        )
        with pytest.raises(ConfigError, match="cannot place table"):
            etl_engines.load("polars").for_run(config).io()

    def test_engine_creates_backends_spark_catalog_route_builds_backends(
        self, etl_engines: EtlEngines
    ) -> None:
        from unittest.mock import MagicMock

        from loom.etl.engines.spark import SparkSourceReader, SparkTargetWriter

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
        self, etl_engines: EtlEngines
    ) -> None:
        lineage = LineageConfig(enabled=True, database="ops")
        config = StorageConfig(engine="polars")
        with pytest.raises(ConfigError, match="observability.lineage.database"):
            etl_engines.load("polars").for_run(config).lineage_writer(lineage)

    def test_lineage_writer_polars_root_returns_writer(self, etl_engines: EtlEngines) -> None:
        lineage = LineageConfig(enabled=True, root=Dsn("s3://bucket/runs"))
        writer = etl_engines.load("polars").for_run(StorageConfig()).lineage_writer(lineage)
        assert writer is not None
        assert type(writer).__name__ == "TargetLineageWriter"

    def test_spark_provider_lineage_writer_root_returns_target_writer_wrapper(self) -> None:
        from unittest.mock import MagicMock

        spark = MagicMock()
        provider = SparkEtlEngine()
        store = LineageConfig(enabled=True, root=Dsn("s3://bucket/runs"))

        writer = provider.for_run(StorageConfig(engine="spark"), spark).lineage_writer(store)
        assert type(writer).__name__ == "TargetLineageWriter"

    def test_target_lineage_writer_direct_module_import_executes_frame_and_append(self) -> None:
        from loom.etl.declarative.expr._refs import TableRef

        writer_module = importlib.reload(importlib.import_module("loom.etl.lineage.sinks._writer"))
        target_writer = _DummyTargetWriter()
        writer = writer_module.TargetLineageWriter(target_writer)

        record = PipelineRunRecord(
            event=EventName.PIPELINE_END,
            run_id="run-1",
            correlation_id=None,
            attempt=1,
            pipeline="DailyPipeline",
            started_at=datetime.now(UTC),
            status=RunStatus.SUCCESS,
            duration_ms=1,
        )

        writer.write_record(record, TableRef("ops.pipeline_runs"))
        assert len(target_writer.build_lineage_frame_calls) == 1
        assert len(target_writer.append_calls) == 1


class TestEtlEngineClientExecutor:
    def test_engine_creates_client_executor_polars_with_clickhouse_url_returns_executor(
        self, etl_engines: EtlEngines
    ) -> None:
        from loom.etl.io.targets._clickhouse import ClickHouseClientExecutor

        config = StorageConfig(
            engine="polars",
            clickhouse=ClickHouseConnection(url=Dsn("clickhouse://user:pass@host:8123/db")),
        )
        executor = etl_engines.load("polars").for_run(config).client_executor()

        assert isinstance(executor, ClickHouseClientExecutor)

    def test_engine_creates_client_executor_polars_without_clickhouse_url_returns_none(
        self, etl_engines: EtlEngines
    ) -> None:
        config = StorageConfig(engine="polars")
        assert etl_engines.load("polars").for_run(config).client_executor() is None

    def test_engine_creates_client_executor_spark_returns_none(
        self, etl_engines: EtlEngines
    ) -> None:
        from unittest.mock import MagicMock

        spark = MagicMock()
        config = StorageConfig(
            engine="spark",
            clickhouse=ClickHouseConnection(url=Dsn("clickhouse://user:pass@host:8123/db")),
        )
        assert etl_engines.load("spark").for_run(config, spark).client_executor() is None


class TestEtlEngineCheckpointIO:
    def test_the_polars_engine_builds_the_polars_backend_for_temp_storage_options(
        self, etl_engines: EtlEngines
    ) -> None:
        config = StorageConfig(
            temp=TempConfig(
                root=Dsn("s3://bucket/checkpoints"),
                storage_options=RedactedMap(
                    {
                        "aws_server_side_encryption": "aws:kms",
                        "aws_sse_kms_key_id": "alias/loom-temp",
                    }
                ),
            )
        )

        result = etl_engines.load("polars").for_run(config).checkpoint_io()

        assert isinstance(result, _PolarsCheckpointIO)

    def test_the_spark_engine_builds_the_spark_backend(self, etl_engines: EtlEngines) -> None:
        from unittest.mock import MagicMock

        config = StorageConfig(engine="spark")

        result = etl_engines.load("spark").for_run(config, MagicMock()).checkpoint_io()

        assert isinstance(result, _SparkCheckpointIO)

    def test_the_spark_engine_warns_encryption_is_lost(
        self, caplog: pytest.LogCaptureFixture, etl_engines: EtlEngines
    ) -> None:
        from unittest.mock import MagicMock

        config = StorageConfig(
            engine="spark",
            temp=TempConfig(
                root=Dsn("s3://bucket/checkpoints"),
                storage_options=RedactedMap({"aws_server_side_encryption": "aws:kms"}),
            ),
        )

        with caplog.at_level(logging.WARNING, logger="loom.etl.engines.spark.engine"):
            etl_engines.load("spark").for_run(config, MagicMock()).checkpoint_io()

        [fields] = CapturedLog(caplog).named(EtlEvent.CHECKPOINT_ENCRYPTION_IGNORED)
        assert fields[EtlKey.OPTION_KEYS] == ["aws_server_side_encryption"]
