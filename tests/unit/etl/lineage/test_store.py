"""Tests for the ETL lineage table store."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import pytest

from loom.core.model.redaction import Dsn
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage._records import EventName, PipelineRunRecord, RunStatus
from loom.etl.lineage.sinks import LineageStore
from loom.etl.lineage.sinks._table import TableLineageStore
from loom.etl.runner._engines import EtlEngines
from loom.etl.runner._wiring import make_lineage_store
from loom.etl.schema import SchemaNotFoundError
from loom.etl.storage import (
    MissingTablePolicy,
    StorageConfig,
    StorageDefaults,
    TablePathConfig,
)

_RECORD = PipelineRunRecord(
    event=EventName.PIPELINE_END,
    run_id="run-1",
    correlation_id=None,
    attempt=1,
    pipeline="DailyPipeline",
    started_at=datetime(2024, 1, 1, tzinfo=UTC),
    status=RunStatus.SUCCESS,
    duration_ms=1,
)


@dataclass(frozen=True)
class _UnknownRecord:
    value: str = "x"


class _RecordingWriter:
    def __init__(self) -> None:
        self.calls: list[tuple[object, TableRef]] = []

    def write_record(self, record: object, ref: TableRef) -> None:
        self.calls.append((record, ref))


class TestTableLineageStore:
    def test_table_lineage_store_prefixes_database_and_forwards_records(self) -> None:
        writer = _RecordingWriter()
        store = TableLineageStore(writer, database="ops")

        store.write_record(_RECORD)

        assert writer.calls == [(_RECORD, TableRef("ops.pipeline_runs"))]

    def test_table_lineage_store_uses_table_name_without_database(self) -> None:
        writer = _RecordingWriter()
        store = TableLineageStore(writer)

        store.write_record(_RECORD)

        assert writer.calls == [(_RECORD, TableRef("pipeline_runs"))]

    def test_table_lineage_store_rejects_unknown_record_types(self) -> None:
        writer = _RecordingWriter()
        store = TableLineageStore(writer)

        record = cast(Any, _UnknownRecord())
        with pytest.raises(TypeError, match="unrecognised record type"):
            store.write_record(record)


def _polars_store(
    tmp_path: Path, policy: MissingTablePolicy, etl_engines: EtlEngines
) -> LineageStore:
    storage = StorageConfig(
        missing_table_policy=policy,
        defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn(str(tmp_path / "lake")))),
    )
    lineage = LineageConfig(enabled=True, root=Dsn(str(tmp_path / "runs")))
    store = make_lineage_store(storage, lineage, etl_engines.load("polars"))
    assert store is not None
    return store


class TestPolarsLineageStore:
    def test_lineage_is_written_under_its_own_root_not_the_table_default(
        self, tmp_path: Path, etl_engines: EtlEngines
    ) -> None:
        _polars_store(tmp_path, MissingTablePolicy.CREATE, etl_engines).write_record(_RECORD)

        assert [path.name for path in tmp_path.iterdir()] == ["runs"]

    def test_the_error_policy_refuses_to_create_a_missing_lineage_table(
        self, tmp_path: Path, etl_engines: EtlEngines
    ) -> None:
        store = _polars_store(tmp_path, MissingTablePolicy.ERROR, etl_engines)

        with pytest.raises(SchemaNotFoundError):
            store.write_record(_RECORD)
