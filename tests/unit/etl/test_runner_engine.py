"""ETL runner engine loading through the root's installed entry points."""

from __future__ import annotations

import logging
from importlib.metadata import EntryPoint
from importlib.util import find_spec
from pathlib import Path

import pytest

from loom.core.config import ConfigError
from loom.core.connections import ClickHouseConnection
from loom.core.model.redaction import Dsn
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.lineage._config import ETLObservabilityConfig, LineageConfig
from loom.etl.pipeline import ETLPipeline
from loom.etl.runner import ETLRunner
from loom.etl.runner._engines import ETLEngines
from loom.etl.storage._config import StorageConfig, TempConfig
from loom.testing import make
from tests.unit.etl.doubles import RunDateIgnoredParams
from tests.unit.etl.engine_doubles import (
    COUNTING_POLARS_ENGINE,
    REAL_POLARS_ENGINE,
    CountingETLEngine,
)


class EmptyPipeline(ETLPipeline[RunDateIgnoredParams]):
    processes = []


class TestETLEngines:
    @pytest.mark.parametrize(
        ("entries", "message"),
        [
            pytest.param(
                [COUNTING_POLARS_ENGINE],
                "Unsupported storage.engine. No ETL engine registered in entry point group "
                "'loom.etl.engines'. Registered engines: polars.",
                id="registered",
            ),
            pytest.param(
                [],
                "Unsupported storage.engine. No ETL engine registered in entry point group "
                "'loom.etl.engines'. Registered engines: none.",
                id="empty",
            ),
        ],
    )
    def test_unknown_engine_names_registered_engines_exactly(
        self, entries: list[EntryPoint], message: str
    ) -> None:
        engines = make(ETLEngines, installed=InstalledEntryPoints(entries))

        with pytest.raises(ConfigError) as error:
            engines.load("duckdb")

        assert str(error.value) == message

    def test_duplicate_engine_warns_and_uses_first(self, caplog: pytest.LogCaptureFixture) -> None:
        engines = make(
            ETLEngines,
            installed=InstalledEntryPoints([COUNTING_POLARS_ENGINE, REAL_POLARS_ENGINE]),
        )

        with caplog.at_level(logging.WARNING, logger="loom.core.plugins.entrypoints"):
            engine = engines.load("polars")

        assert (type(engine).__name__, [record.msg for record in caplog.records]) == (
            "CountingETLEngine",
            ["loom.plugins.entry_point_duplicated"],
        )

    @pytest.mark.parametrize(
        ("engine", "expected"),
        [
            pytest.param("polars", "PolarsETLEngine", id="polars"),
            pytest.param(
                "spark",
                "SparkETLEngine",
                id="spark",
                marks=pytest.mark.skipif(
                    find_spec("pyspark") is None, reason="pyspark is not installed"
                ),
            ),
        ],
    )
    def test_resolves_registered_engines(
        self, etl_engines: ETLEngines, engine: str, expected: str
    ) -> None:
        assert type(etl_engines.load(engine)).__name__ == expected


class TestETLRunnerEngine:
    def test_from_config_asks_one_engine_for_every_piece_the_config_declares(
        self, counting_installed: InstalledEntryPoints
    ) -> None:
        storage = make(
            StorageConfig,
            clickhouse=make(ClickHouseConnection, url=Dsn("clickhouse://host:8123/default")),
            temp=make(TempConfig, root=Dsn("s3://bucket/temps")),
        )
        observability = make(
            ETLObservabilityConfig,
            lineage=make(LineageConfig, enabled=True, root=Dsn("s3://bucket/lineage")),
        )

        ETLRunner.from_config(storage, observability=observability, installed=counting_installed)

        assert (
            CountingETLEngine.instances,
            CountingETLEngine.run_calls,
            CountingETLEngine.backend_calls,
            CountingETLEngine.lineage_calls,
            CountingETLEngine.client_calls,
            CountingETLEngine.temp_calls,
        ) == (1, 1, 1, 1, 1, 1)

    def test_from_config_asks_for_no_lineage_writer_nor_temp_io_it_does_not_declare(
        self, counting_installed: InstalledEntryPoints
    ) -> None:
        ETLRunner.from_config(make(StorageConfig), installed=counting_installed)

        assert (CountingETLEngine.lineage_calls, CountingETLEngine.temp_calls) == (0, 0)

    def test_a_run_writes_its_lineage_to_the_tables_of_the_declared_database(
        self, counting_installed: InstalledEntryPoints
    ) -> None:
        observability = make(
            ETLObservabilityConfig, lineage=make(LineageConfig, enabled=True, database="ops")
        )
        runner = ETLRunner.from_config(
            make(StorageConfig), observability=observability, installed=counting_installed
        )

        runner.run(EmptyPipeline, make(RunDateIgnoredParams))

        assert CountingETLEngine.lineage_refs == [TableRef("ops.pipeline_runs")]

    def test_from_yaml_forwards_installed(
        self, tmp_path: Path, counting_installed: InstalledEntryPoints
    ) -> None:
        path = tmp_path / "etl.yaml"
        path.write_text("storage:\n  engine: polars\n")

        ETLRunner.from_yaml(str(path), installed=counting_installed)

        assert CountingETLEngine.instances == 1

    def test_from_dict_forwards_installed(self, counting_installed: InstalledEntryPoints) -> None:
        ETLRunner.from_dict({"engine": "polars"}, installed=counting_installed)

        assert CountingETLEngine.instances == 1
