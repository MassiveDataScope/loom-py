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
from loom.etl.lineage._config import ETLObservabilityConfig, LineageConfig
from loom.etl.runner import ETLRunner
from loom.etl.runner._engines import EtlEngines
from loom.etl.storage._config import StorageConfig
from loom.testing import make
from tests.unit.etl.engine_doubles import (
    COUNTING_POLARS_ENGINE,
    REAL_POLARS_ENGINE,
    CountingPolarsEtlEngine,
)


class TestEtlEngines:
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
        engines = make(EtlEngines, installed=InstalledEntryPoints(entries))

        with pytest.raises(ConfigError) as error:
            engines.load("duckdb")

        assert str(error.value) == message

    def test_duplicate_engine_warns_and_uses_first(self, caplog: pytest.LogCaptureFixture) -> None:
        engines = make(
            EtlEngines,
            installed=InstalledEntryPoints([COUNTING_POLARS_ENGINE, REAL_POLARS_ENGINE]),
        )

        with caplog.at_level(logging.WARNING, logger="loom.core.plugins.entrypoints"):
            engine = engines.load("polars")

        assert (type(engine).__name__, [record.msg for record in caplog.records]) == (
            "CountingPolarsEtlEngine",
            ["loom.plugins.entry_point_duplicated"],
        )

    @pytest.mark.parametrize(
        ("engine", "expected"),
        [
            pytest.param("polars", "PolarsEtlEngine", id="polars"),
            pytest.param(
                "spark",
                "SparkEtlEngine",
                id="spark",
                marks=pytest.mark.skipif(
                    find_spec("pyspark") is None, reason="pyspark is not installed"
                ),
            ),
        ],
    )
    def test_resolves_registered_engines(
        self, etl_engines: EtlEngines, engine: str, expected: str
    ) -> None:
        assert type(etl_engines.load(engine)).__name__ == expected


class TestETLRunnerEngine:
    def test_from_config_loads_one_engine_for_backends_lineage_and_client(
        self, counting_installed: InstalledEntryPoints
    ) -> None:
        storage = make(
            StorageConfig,
            clickhouse=make(ClickHouseConnection, url=Dsn("clickhouse://host:8123/default")),
        )
        observability = make(
            ETLObservabilityConfig,
            lineage=make(LineageConfig, enabled=True, root=Dsn("s3://bucket/lineage")),
        )

        ETLRunner.from_config(storage, observability, installed=counting_installed)

        assert (
            CountingPolarsEtlEngine.instances,
            CountingPolarsEtlEngine.backend_calls,
            CountingPolarsEtlEngine.lineage_calls,
            CountingPolarsEtlEngine.client_calls,
        ) == (1, 1, 1, 1)

    def test_from_yaml_forwards_installed(
        self, tmp_path: Path, counting_installed: InstalledEntryPoints
    ) -> None:
        path = tmp_path / "etl.yaml"
        path.write_text("storage:\n  engine: polars\n")

        ETLRunner.from_yaml(str(path), installed=counting_installed)

        assert CountingPolarsEtlEngine.instances == 1

    def test_from_dict_forwards_installed(self, counting_installed: InstalledEntryPoints) -> None:
        ETLRunner.from_dict({"engine": "polars"}, installed=counting_installed)

        assert CountingPolarsEtlEngine.instances == 1
