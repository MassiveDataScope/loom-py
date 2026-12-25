"""How much work each Polars write form does, and the commit it reports."""

from __future__ import annotations

import logging
import shutil
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import DeltaError
from polars.io.plugins import register_io_source

from loom.etl.declarative import Format
from loom.etl.declarative.expr import col
from loom.etl.declarative.expr._params import params as p
from loom.etl.declarative.source import TableSourceSpec
from loom.etl.declarative.target import (
    AppendSpec,
    ReplaceBySpec,
    ReplacePartitionValuesSpec,
    ReplaceSpec,
    ReplaceWhereSpec,
    TargetSpec,
)
from loom.etl.declarative.target._file import FileSpec
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.schema import LoomDtype, SchemaNotFoundError
from loom.testing import make
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.doubles import UPDATE, UPSERT
from tests.unit.etl.engines._historify_contract import _snapshot_spec
from tests.unit.etl.engines.doubles import LakeFolder, PolarsEngine, RunDateParams

from .doubles import DeltaOpens, RecordedStep

_HISTORY = _snapshot_spec(keys=("id",))
_SCOPED_HISTORY = replace(_HISTORY, partition_scope=("year",))
_REF = _HISTORY.table_ref
_COLUMNS: dict[str, list[Any]] = {"id": [1, 2], "year": [2026, 2026], "team_id": [10, 20]}
_BATCH = pl.DataFrame(_COLUMNS)
_FIRST_RUN = RunDateParams(run_date=date(2026, 1, 1))
_SECOND_RUN = RunDateParams(run_date=date(2026, 1, 2))


def _seed_partitioned(engine: PolarsEngine, spec: TargetSpec) -> None:
    """Create the table *spec* writes, partitioned by year."""
    engine.seed(_REF.ref, _COLUMNS, dict.fromkeys(_COLUMNS, LoomDtype.INT64), ("year",))


def _seed_history(engine: PolarsEngine, spec: TargetSpec) -> None:
    """Create the history *spec* writes by a first run of it."""
    engine.writer.write(_BATCH.lazy(), spec, _FIRST_RUN)


def _seed_nothing(engine: PolarsEngine, spec: TargetSpec) -> None:
    """Leave the destination of *spec* absent, so the write creates it."""


@dataclass(frozen=True, slots=True)
class _WriteForm:
    """A write to measure: its spec, how its table is seeded, the batch its step returns.

    ``opens`` is how many Delta tables the write opens: one for an existing
    table, two for a create (its absence check, then delta-rs's own before it
    creates) and none for a file.
    """

    spec: TargetSpec
    seed: Callable[[PolarsEngine, TargetSpec], None] = _seed_partitioned
    batch: pl.DataFrame = field(default_factory=_BATCH.clone)
    opens: int = 1


_WRITE_FORMS: dict[str, _WriteForm] = {
    "append": _WriteForm(AppendSpec(table_ref=_REF)),
    "replace": _WriteForm(ReplaceSpec(table_ref=_REF)),
    "replace_where": _WriteForm(
        ReplaceWhereSpec(table_ref=_REF, replace_predicate=col("year") == p.run_date.year)
    ),
    "replace_partitions_columns": _WriteForm(
        ReplaceBySpec(table_ref=_REF, columns=("year",), partitioned=True)
    ),
    "replace_partitions_values": _WriteForm(
        ReplacePartitionValuesSpec(table_ref=_REF, values=(("year", p.run_date.year),))
    ),
    "replace_by": _WriteForm(ReplaceBySpec(table_ref=_REF, columns=("year",))),
    "replace_by_streaming": _WriteForm(
        ReplaceBySpec(table_ref=_REF, columns=("year",), streaming=True)
    ),
    "upsert": _WriteForm(replace(UPSERT, table_ref=_REF)),
    "update": _WriteForm(replace(UPDATE, table_ref=_REF)),
    "upsert_delete_flag": _WriteForm(
        replace(UPSERT, table_ref=_REF, delete_flag="_deleted"),
        batch=_BATCH.with_columns(pl.Series("_deleted", [False, True])),
    ),
    "historify": _WriteForm(_HISTORY, _seed_history),
    "historify_scoped": _WriteForm(_SCOPED_HISTORY, _seed_history),
    "create_by_replace": _WriteForm(ReplaceSpec(table_ref=_REF), _seed_nothing, opens=2),
    "create_by_replace_by_streaming": _WriteForm(
        ReplaceBySpec(table_ref=_REF, columns=("year",), streaming=True), _seed_nothing, opens=2
    ),
    "create_by_historify": _WriteForm(_HISTORY, _seed_nothing, opens=2),
    "file_csv": _WriteForm(FileSpec(path="out.csv", format=Format.CSV), _seed_nothing, opens=0),
    "file_json": _WriteForm(FileSpec(path="out.json", format=Format.JSON), _seed_nothing, opens=0),
    "file_parquet": _WriteForm(
        FileSpec(path="out.parquet", format=Format.PARQUET), _seed_nothing, opens=0
    ),
}


@dataclass(frozen=True, slots=True)
class _WriteWork:
    """The work one write did: step plan runs and Delta table opens."""

    plan_runs: int
    delta_opens: int


@pytest.fixture
def measure_write(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> Callable[[_WriteForm], _WriteWork]:
    """Seed the table a form writes, then run its write once from its root and count the work."""

    def _measure(form: _WriteForm) -> _WriteWork:
        root = tmp_path_factory.mktemp("delta")
        engine = PolarsEngine(root)
        form.seed(engine, form.spec)
        step = RecordedStep(form.batch)
        with monkeypatch.context() as patch:
            patch.chdir(root)
            opens = DeltaOpens(patch)
            engine.writer.write(step.frame, form.spec, _SECOND_RUN)
        return _WriteWork(plan_runs=step.runs, delta_opens=opens.count)

    return _measure


class TestWriteWork:
    @pytest.mark.parametrize("form", _WRITE_FORMS.values(), ids=_WRITE_FORMS.keys())
    def test_a_write_runs_its_plan_once_and_opens_only_the_tables_its_form_needs(
        self, form: _WriteForm, measure_write: Callable[[_WriteForm], _WriteWork]
    ) -> None:
        work = measure_write(form)

        assert work == _WriteWork(plan_runs=1, delta_opens=form.opens)

    def test_a_historify_refused_for_a_missing_table_never_runs_the_step_plan(
        self, lake_folder: LakeFolder
    ) -> None:
        step = RecordedStep(_BATCH)
        writer = lake_folder.writer()

        with pytest.raises(SchemaNotFoundError):
            writer.write(step.frame, _HISTORY, _FIRST_RUN)

        assert step.runs == 0


class TestCommitLog:
    @pytest.mark.parametrize(
        ("spec", "rows"),
        [(AppendSpec(table_ref=_REF), 1), (replace(UPSERT, table_ref=_REF), 2)],
        ids=["append", "upsert_rewriting_the_unmatched_row"],
    )
    def test_a_write_logs_the_version_rows_and_files_it_committed(
        self, spec: TargetSpec, rows: int, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        engine = PolarsEngine(tmp_path)
        _seed_partitioned(engine, spec)

        with caplog.at_level(logging.INFO):
            engine.writer.write(_BATCH.head(1).lazy(), spec, _SECOND_RUN)

        [fields] = CapturedLog(caplog).named(ETLEvent.DELTA_WRITE_COMMITTED)
        committed = (fields[ETLKey.VERSION], fields[ETLKey.ROWS], fields[ETLKey.FILES])
        assert committed == (1, rows, 1)

    def test_a_merge_that_changes_nothing_logs_it_unchanged_and_no_commit(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        engine = PolarsEngine(tmp_path)
        spec = replace(UPDATE, table_ref=_REF)
        _seed_partitioned(engine, spec)
        unmatched = pl.LazyFrame({"id": [99], "year": [2026], "team_id": [990]})

        with caplog.at_level(logging.INFO):
            engine.writer.write(unmatched, spec, _SECOND_RUN)

        log = CapturedLog(caplog)
        unchanged = [fields[ETLKey.VERSION] for fields in log.named(ETLEvent.DELTA_MERGE_UNCHANGED)]
        assert (unchanged, log.named(ETLEvent.DELTA_WRITE_COMMITTED)) == ([0], [])

    def test_an_unreadable_history_warns_naming_the_write_and_keeps_its_rows(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        monkeypatch: pytest.MonkeyPatch,
        lake_folder: LakeFolder,
    ) -> None:
        engine = PolarsEngine(tmp_path)
        spec = make(AppendSpec, table_ref=_REF)
        _seed_partitioned(engine, spec)

        def _unreadable(*_: Any, **__: Any) -> Any:
            raise OSError("history unreadable")

        with monkeypatch.context() as patch, caplog.at_level(logging.WARNING):
            patch.setattr(DeltaTable, "history", _unreadable)
            engine.writer.write(_BATCH.lazy(), spec, _SECOND_RUN)

        [fields] = CapturedLog(caplog).named(ETLEvent.DELTA_COMMIT_UNREADABLE)
        warned = (fields[ETLKey.MODE], fields[ETLKey.URI], len(engine.stored(_REF.ref)))
        assert warned == ("append", str(lake_folder.table_path(_REF)), 2 * _BATCH.height)


class TestEarlierWritesSeen:
    @pytest.mark.parametrize(
        ("spec", "batch", "teams"),
        [
            (
                AppendSpec(table_ref=_REF),
                {"id": [4], "year": [2026], "team_id": [40]},
                [10, 20, 30, 40],
            ),
            (
                replace(UPSERT, table_ref=_REF),
                {"id": [3, 4], "year": [2026, 2026], "team_id": [31, 40]},
                [10, 20, 31, 40],
            ),
        ],
        ids=["append", "upsert"],
    )
    def test_a_write_after_another_builds_on_its_commit(
        self, spec: TargetSpec, batch: dict[str, list[int]], teams: list[int], tmp_path: Path
    ) -> None:
        engine = PolarsEngine(tmp_path)
        _seed_partitioned(engine, spec)
        earlier = pl.LazyFrame({"id": [3], "year": [2026], "team_id": [30]})
        engine.writer.write(earlier, AppendSpec(table_ref=_REF), _FIRST_RUN)

        engine.writer.write(pl.LazyFrame(batch), spec, _SECOND_RUN)

        read = engine.reader.read(TableSourceSpec(alias="teams", table_ref=_REF), None)
        assert read.sort("id").collect()["team_id"].to_list() == teams


class TestTableCreatedDuringTheStep:
    def test_a_create_fails_on_a_table_another_writer_created_and_keeps_its_rows(
        self, tmp_path: Path, lake_folder: LakeFolder
    ) -> None:
        engine = PolarsEngine(tmp_path)
        other = pl.DataFrame({"id": [9], "year": [2026], "team_id": [90]})

        def _creating_scan(*_: Any) -> Iterator[pl.DataFrame]:
            write_deltalake(str(lake_folder.table_path(_REF)), other)
            yield _BATCH

        step = register_io_source(_creating_scan, schema=_BATCH.schema)

        with pytest.raises(DeltaError, match="already exists"):
            engine.writer.write(step, make(ReplaceSpec, table_ref=_REF), _SECOND_RUN)

        assert engine.stored(_REF.ref) == other.to_dicts()


class TestHistoryRemovedMidWrite:
    @pytest.mark.parametrize("spec", [_HISTORY, _SCOPED_HISTORY], ids=["full", "scoped"])
    def test_a_history_removed_while_the_step_runs_fails_the_write(
        self, spec: TargetSpec, tmp_path: Path, lake_folder: LakeFolder
    ) -> None:
        engine = PolarsEngine(tmp_path)
        _seed_history(engine, spec)

        def _removing_scan(*_: Any) -> Iterator[pl.DataFrame]:
            shutil.rmtree(lake_folder.table_path(_REF))
            yield _BATCH

        step = register_io_source(_removing_scan, schema=_BATCH.schema)

        with pytest.raises(FileNotFoundError):
            engine.writer.write(step, spec, _SECOND_RUN)


def _committing_step(path: Path, batch: pl.DataFrame, new_id: int) -> pl.LazyFrame:
    """A step returning *batch* that, while it is collected, appends a copy of a stored row.

    The copy is the stored row of ``id`` 1 under *new_id*, committed by another writer.
    """

    def _scan(*_: Any) -> Iterator[pl.DataFrame]:
        stored = pl.read_delta(str(path)).filter(pl.col("id") == 1).head(1)
        write_deltalake(str(path), stored.with_columns(pl.lit(new_id).alias("id")), mode="append")
        yield batch

    return register_io_source(_scan, schema=batch.schema)


class TestCommitDuringTheStep:
    @pytest.mark.parametrize(
        ("spec", "seed", "batch", "ids"),
        [
            (
                replace(UPSERT, table_ref=_REF),
                _seed_partitioned,
                pl.DataFrame({"id": [3], "year": [2026], "team_id": [31]}),
                [1, 2, 3],
            ),
            (
                make(
                    ReplaceWhereSpec,
                    table_ref=_REF,
                    replace_predicate=col("year") == p.run_date.year,
                ),
                _seed_partitioned,
                pl.DataFrame({"id": [4], "year": [2026], "team_id": [40]}),
                [4],
            ),
            (_SCOPED_HISTORY, _seed_history, _BATCH, [1, 2, 3]),
        ],
        ids=["merge", "replace_where", "scoped_historify"],
    )
    def test_a_write_builds_on_a_commit_made_while_its_step_ran(
        self,
        spec: TargetSpec,
        seed: Callable[[PolarsEngine, TargetSpec], None],
        batch: pl.DataFrame,
        ids: list[int],
        tmp_path: Path,
        lake_folder: LakeFolder,
    ) -> None:
        engine = PolarsEngine(tmp_path)
        seed(engine, spec)
        step = _committing_step(lake_folder.table_path(_REF), batch, new_id=3)

        engine.writer.write(step, spec, _SECOND_RUN)

        assert sorted(row["id"] for row in engine.stored(_REF.ref)) == ids
