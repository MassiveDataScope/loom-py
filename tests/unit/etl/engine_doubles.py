"""Counting ETL engines exposed through test entry points."""

from __future__ import annotations

from importlib.metadata import EntryPoint
from typing import Any, cast

from loom.etl.checkpoint import CheckpointIO
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage._records import LineageRecord
from loom.etl.lineage.sinks import LineageWriter
from loom.etl.ports.contracts import (
    ClientCommandExecutor,
    RunBackends,
    SourceReader,
    TargetWriter,
)
from loom.etl.storage._config import StorageConfig


class CountingEtlEngine:
    """Count what a runner asks of the ETL engine port during assembly."""

    instances = 0
    run_calls = 0
    backend_calls = 0
    lineage_calls = 0
    client_calls = 0
    checkpoint_calls = 0
    lineage_refs: list[TableRef] = []
    table_path_uris: list[str] = []

    def __init__(self) -> None:
        type(self).instances += 1

    def for_run(self, storage: StorageConfig, spark: Any = None) -> RunBackends:
        type(self).run_calls += 1
        table_path = storage.defaults.table_path
        if table_path is not None:
            type(self).table_path_uris.append(str(table_path.uri))
        return CountingRunBackends()


class CountingRunBackends:
    """Inert run backends that count each piece on :class:`CountingEtlEngine`."""

    def io(self) -> tuple[SourceReader, TargetWriter]:
        CountingEtlEngine.backend_calls += 1
        return cast(SourceReader, object()), cast(TargetWriter, object())

    def lineage_writer(self, lineage: LineageConfig) -> LineageWriter:
        CountingEtlEngine.lineage_calls += 1
        return RecordingLineageWriter()

    def client_executor(self) -> ClientCommandExecutor | None:
        CountingEtlEngine.client_calls += 1
        return cast(ClientCommandExecutor, object())

    def checkpoint_io(self) -> CheckpointIO:
        CountingEtlEngine.checkpoint_calls += 1
        return cast(CheckpointIO, object())


class RecordingLineageWriter:
    """Record on :class:`CountingEtlEngine` the table each lineage record goes to."""

    def write_record(self, record: LineageRecord, table_ref: TableRef, /) -> None:
        CountingEtlEngine.lineage_refs.append(table_ref)


COUNTING_POLARS_ENGINE = EntryPoint(
    name="polars",
    value="tests.unit.etl.engine_doubles:CountingEtlEngine",
    group="loom.etl.engines",
)
COUNTING_DOUBLE_AS_SPARK = EntryPoint(
    name="spark",
    value="tests.unit.etl.engine_doubles:CountingEtlEngine",
    group="loom.etl.engines",
)
COUNTING_REAL_SPARK_ENGINE = EntryPoint(
    name="spark",
    value="tests.unit.etl.spark_engine_double:CountingSparkEtlEngine",
    group="loom.etl.engines",
)
REAL_POLARS_ENGINE = EntryPoint(
    name="polars",
    value="loom.etl.engines.polars.engine:PolarsEtlEngine",
    group="loom.etl.engines",
)
