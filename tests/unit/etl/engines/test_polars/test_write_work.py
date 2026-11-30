"""How much work each Polars write form does: step plan runs and Delta table opens."""

from __future__ import annotations

import shutil
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from polars.io.plugins import register_io_source

from loom.etl import Format, col
from loom.etl.declarative.expr._params import params as p
from loom.etl.declarative.target import (
    AppendSpec,
    ReplaceBySpec,
    ReplacePartitionValuesSpec,
    ReplaceSpec,
    ReplaceWhereSpec,
    TargetSpec,
)
from loom.etl.declarative.target._file import FileSpec
from loom.etl.schema import LoomDtype, SchemaNotFoundError
from tests.unit.etl.doubles import UPDATE, UPSERT
from tests.unit.etl.engines._historify_contract import _snapshot_spec
from tests.unit.etl.engines.doubles import PolarsEngine, RunDateParams, table_path

from .doubles import DeltaOpens, RecordedStep, make_polars_writer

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
    """A write to measure: its spec, how its table is seeded, and the batch its step returns."""

    spec: TargetSpec
    seed: Callable[[PolarsEngine, TargetSpec], None] = _seed_partitioned
    batch: pl.DataFrame = field(default_factory=_BATCH.clone)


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
    "create_by_replace": _WriteForm(ReplaceSpec(table_ref=_REF), _seed_nothing),
    "create_by_replace_by_streaming": _WriteForm(
        ReplaceBySpec(table_ref=_REF, columns=("year",), streaming=True), _seed_nothing
    ),
    "create_by_historify": _WriteForm(_HISTORY, _seed_nothing),
    "file_csv": _WriteForm(FileSpec(path="out.csv", format=Format.CSV), _seed_nothing),
    "file_json": _WriteForm(FileSpec(path="out.json", format=Format.JSON), _seed_nothing),
    "file_parquet": _WriteForm(FileSpec(path="out.parquet", format=Format.PARQUET), _seed_nothing),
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


class TestStepPlanRuns:
    @pytest.mark.parametrize("form", _WRITE_FORMS.values(), ids=_WRITE_FORMS.keys())
    def test_the_step_plan_runs_once_per_write(
        self, form: _WriteForm, measure_write: Callable[[_WriteForm], _WriteWork]
    ) -> None:
        work = measure_write(form)

        assert work.plan_runs == 1

    def test_a_historify_refused_for_a_missing_table_never_runs_the_step_plan(
        self, delta_root: Path
    ) -> None:
        step = RecordedStep(_BATCH)

        with pytest.raises(SchemaNotFoundError):
            make_polars_writer(delta_root).write(step.frame, _HISTORY, _FIRST_RUN)

        assert step.runs == 0


class TestPartitionCheckOpens:
    @pytest.mark.parametrize(
        ("partitioned", "unchecked"),
        [
            (_WRITE_FORMS["replace_partitions_columns"], _WRITE_FORMS["replace_by"]),
            (_WRITE_FORMS["replace_partitions_values"], _WRITE_FORMS["replace_where"]),
        ],
        ids=["columns", "values"],
    )
    def test_checking_the_physical_partitions_opens_no_extra_delta_table(
        self,
        partitioned: _WriteForm,
        unchecked: _WriteForm,
        measure_write: Callable[[_WriteForm], _WriteWork],
    ) -> None:
        checked_work = measure_write(partitioned)
        unchecked_work = measure_write(unchecked)

        assert checked_work.delta_opens == unchecked_work.delta_opens


class TestHistoryRemovedMidWrite:
    @pytest.mark.parametrize("spec", [_HISTORY, _SCOPED_HISTORY], ids=["full", "scoped"])
    def test_a_history_removed_while_the_step_runs_fails_the_write(
        self, spec: TargetSpec, tmp_path: Path
    ) -> None:
        engine = PolarsEngine(tmp_path)
        _seed_history(engine, spec)

        def _removing_scan(*_: Any) -> Iterator[pl.DataFrame]:
            shutil.rmtree(table_path(tmp_path, _REF))
            yield _BATCH

        step = register_io_source(_removing_scan, schema=_BATCH.schema)

        with pytest.raises(FileNotFoundError):
            engine.writer.write(step, spec, _SECOND_RUN)
