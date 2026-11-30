"""How much work each Polars write form does: step plan runs and Delta table opens."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import DeltaTable
from polars.io.plugins import register_io_source

from loom.etl import col
from loom.etl.declarative.expr._params import params as p
from loom.etl.declarative.target import (
    AppendSpec,
    ReplaceBySpec,
    ReplacePartitionValuesSpec,
    ReplaceSpec,
    ReplaceWhereSpec,
    TargetSpec,
    UpsertSpec,
)
from loom.etl.declarative.target._history import HistorifySpec
from loom.etl.schema import LoomDtype
from loom.etl.schema._schema import SchemaNotFoundError
from tests.unit.etl.doubles import UPDATE, UPSERT
from tests.unit.etl.engines._historify_contract import _snapshot_spec
from tests.unit.etl.engines.doubles import PolarsEngine, RunDateParams

from .doubles import make_polars_writer

_HISTORY = _snapshot_spec(keys=("id",))
_REF = _HISTORY.table_ref
_COLUMNS: dict[str, list[Any]] = {"id": [1, 2], "year": [2026, 2026], "team_id": [10, 20]}
_BATCH = pl.DataFrame(_COLUMNS)
_FIRST_RUN = RunDateParams(run_date=date(2026, 1, 1))
_SECOND_RUN = RunDateParams(run_date=date(2026, 1, 2))

_WRITE_FORMS: dict[str, TargetSpec] = {
    "append": AppendSpec(table_ref=_REF),
    "replace": ReplaceSpec(table_ref=_REF),
    "replace_where": ReplaceWhereSpec(
        table_ref=_REF, replace_predicate=col("year") == p.run_date.year
    ),
    "replace_partitions_columns": ReplaceBySpec(
        table_ref=_REF, columns=("year",), partitioned=True
    ),
    "replace_partitions_values": ReplacePartitionValuesSpec(
        table_ref=_REF, values=(("year", p.run_date.year),)
    ),
    "replace_by": ReplaceBySpec(table_ref=_REF, columns=("year",)),
    "replace_by_streaming": ReplaceBySpec(table_ref=_REF, columns=("year",), streaming=True),
    "upsert": replace(UPSERT, table_ref=_REF),
    "update": replace(UPDATE, table_ref=_REF),
    "upsert_delete_flag": replace(UPSERT, table_ref=_REF, delete_flag="_deleted"),
    "historify": _HISTORY,
    "historify_scoped": replace(_HISTORY, partition_scope=("year",)),
}

StepFactory = Callable[[pl.DataFrame], tuple[pl.LazyFrame, list[None]]]


@dataclass(frozen=True, slots=True)
class _WriteWork:
    """The work one write did: step plan runs and Delta table opens."""

    plan_runs: int
    delta_opens: int


def _step_batch(spec: TargetSpec) -> pl.DataFrame:
    """The batch a step returns for *spec*: an upsert deleting by a flag also carries the flag."""
    match spec:
        case UpsertSpec(delete_flag=str(flag)):
            return _BATCH.with_columns(pl.Series(flag, [False, True]))
        case _:
            return _BATCH


def _seed(engine: PolarsEngine, spec: TargetSpec) -> None:
    """Create the table *spec* writes: a history by a first run, else partitioned by year."""
    match spec:
        case HistorifySpec():
            engine.writer.write(_BATCH.lazy(), spec, _FIRST_RUN)
        case _:
            schema = dict.fromkeys(_COLUMNS, LoomDtype.INT64)
            engine.seed(_REF.ref, _COLUMNS, schema, partition_by=("year",))


@pytest.fixture
def counted_step() -> StepFactory:
    """Build a step frame over a batch, with the log it grows by one per plan execution.

    Relies on polars' unstable ``register_io_source``: polars calls the source once
    each time it executes a plan that reads it, whatever entry point runs the plan.
    """

    def _build(batch: pl.DataFrame) -> tuple[pl.LazyFrame, list[None]]:
        runs: list[None] = []

        def _scan(*_: Any) -> Iterator[pl.DataFrame]:
            runs.append(None)
            yield batch

        return register_io_source(_scan, schema=batch.schema), runs

    return _build


@pytest.fixture
def measure_write(
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
    counted_step: StepFactory,
) -> Callable[[TargetSpec], _WriteWork]:
    """Seed the table a spec writes, then run its write once and count the work done."""

    def _measure(spec: TargetSpec) -> _WriteWork:
        engine = PolarsEngine(tmp_path_factory.mktemp("delta"))
        _seed(engine, spec)
        frame, runs = counted_step(_step_batch(spec))
        opens = 0
        open_table = DeltaTable.__init__

        def _counting_open(table: DeltaTable, *args: Any, **kwargs: Any) -> None:
            nonlocal opens
            opens += 1
            open_table(table, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(DeltaTable, "__init__", _counting_open)
            engine.writer.write(frame, spec, _SECOND_RUN)
        return _WriteWork(plan_runs=len(runs), delta_opens=opens)

    return _measure


class TestStepPlanRuns:
    @pytest.mark.parametrize("spec", _WRITE_FORMS.values(), ids=_WRITE_FORMS.keys())
    def test_the_step_plan_runs_once_per_write(
        self, spec: TargetSpec, measure_write: Callable[[TargetSpec], _WriteWork]
    ) -> None:
        work = measure_write(spec)

        assert work.plan_runs == 1

    def test_a_historify_refused_for_a_missing_table_never_runs_the_step_plan(
        self, delta_root: Path, counted_step: StepFactory
    ) -> None:
        frame, runs = counted_step(_BATCH)

        with pytest.raises(SchemaNotFoundError):
            make_polars_writer(delta_root).write(frame, _HISTORY, _FIRST_RUN)

        assert runs == []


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
        partitioned: TargetSpec,
        unchecked: TargetSpec,
        measure_write: Callable[[TargetSpec], _WriteWork],
    ) -> None:
        opens = measure_write(partitioned).delta_opens

        assert opens == measure_write(unchecked).delta_opens
