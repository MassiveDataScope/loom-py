"""Counting ETL engines exposed through test entry points."""

from __future__ import annotations

from importlib.metadata import EntryPoint
from typing import Any, cast

from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage.sinks import LineageWriter
from loom.etl.ports.contracts import ClientCommandExecutor, SourceReader, TargetWriter
from loom.etl.storage._config import StorageConfig


class CountingPolarsEtlEngine:
    """Count calls to the ETL engine port during runner assembly."""

    instances = 0
    backend_calls = 0
    lineage_calls = 0
    client_calls = 0

    def __init__(self) -> None:
        type(self).instances += 1

    def create_backends(
        self, config: StorageConfig, spark: Any = None
    ) -> tuple[SourceReader, TargetWriter]:
        type(self).backend_calls += 1
        return cast(SourceReader, object()), cast(TargetWriter, object())

    def create_lineage_writer(
        self, config: StorageConfig, lineage: LineageConfig, spark: Any = None
    ) -> LineageWriter:
        type(self).lineage_calls += 1
        return cast(LineageWriter, object())

    def create_client_executor(
        self, config: StorageConfig, spark: Any = None
    ) -> ClientCommandExecutor | None:
        type(self).client_calls += 1
        return cast(ClientCommandExecutor, object())


COUNTING_POLARS_ENGINE = EntryPoint(
    name="polars",
    value="tests.unit.etl.engine_doubles:CountingPolarsEtlEngine",
    group="loom.etl.engines",
)
COUNTING_SPARK_ENGINE = EntryPoint(
    name="spark",
    value="tests.unit.etl.spark_engine_double:CountingSparkEtlEngine",
    group="loom.etl.engines",
)
REAL_POLARS_ENGINE = EntryPoint(
    name="polars",
    value="loom.etl.engines.polars.engine:PolarsEtlEngine",
    group="loom.etl.engines",
)
