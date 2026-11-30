"""How much work each Polars write form does: step plan runs and Delta table opens."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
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
)
from loom.etl.schema._schema import SchemaNotFoundError
from loom.etl.storage._config import MissingTablePolicy
from tests.unit.etl.doubles import UPDATE, UPSERT
from tests.unit.etl.engines._historify_contract import _snapshot_spec
from tests.unit.etl.engines.doubles import RunDateParams

from .doubles import make_polars_writer

_HISTORY = _snapshot_spec(keys=("id",))
_SCOPED_HISTORY = replace(_HISTORY, partition_scope=("year",))
_REF = _HISTORY.table_ref
_BATCH = pl.DataFrame({"id": [1, 2], "year": [2026, 2026], "team_id": [10, 20]})
_REPLACE_BY = ReplaceBySpec(table_ref=_REF, columns=("year",))
_REPLACE_PARTITIONS = replace(_REPLACE_BY, partitioned=True)
_UPSERT = replace(UPSERT, table_ref=_REF)

StepFactory = Callable[[pl.DataFrame], tuple[pl.LazyFrame, list[None]]]


@dataclass(frozen=True)
class _WriteForm:
    """A write form, the batch its step returns, and the write that seeds its table."""

    spec: TargetSpec
    batch: pl.DataFrame = field(default_factory=_BATCH.clone)
    seed: TargetSpec = _REPLACE_PARTITIONS


_WRITE_FORMS = {
    "append": _WriteForm(AppendSpec(table_ref=_REF)),
    "replace": _WriteForm(ReplaceSpec(table_ref=_REF)),
    "replace_where": _WriteForm(
        ReplaceWhereSpec(table_ref=_REF, replace_predicate=col("year") == p.run_date.year)
    ),
    "replace_partitions_columns": _WriteForm(_REPLACE_PARTITIONS),
    "replace_partitions_values": _WriteForm(
        ReplacePartitionValuesSpec(table_ref=_REF, values=(("year", p.run_date.year),))
    ),
    "replace_by": _WriteForm(_REPLACE_BY),
    "replace_by_streaming": _WriteForm(replace(_REPLACE_BY, streaming=True)),
    "upsert": _WriteForm(_UPSERT),
    "update": _WriteForm(replace(UPDATE, table_ref=_REF)),
    "upsert_delete_flag": _WriteForm(
        replace(_UPSERT, delete_flag="_deleted"),
        batch=_BATCH.with_columns(pl.Series("_deleted", [False, True])),
    ),
    "historify": _WriteForm(_HISTORY, seed=_HISTORY),
    "historify_scoped": _WriteForm(_SCOPED_HISTORY, seed=_SCOPED_HISTORY),
}


@dataclass(frozen=True, slots=True)
class _WriteWork:
    """The work one write did: step plan runs and Delta table opens."""

    plan_runs: int
    delta_opens: int


@pytest.fixture
def counted_step() -> StepFactory:
    """Build a step frame over a batch, with the log it grows by one per plan execution.

    Relies on polars' unstable ``register_io_source``: polars calls the source once
    each time it executes a plan that reads it, whatever entry point runs the plan.
    """

    def _build(batch: pl.DataFrame) -> tuple[pl.LazyFrame, list[None]]:
        runs: list[None] = []

        def _scan(
            with_columns: list[str] | None, predicate: pl.Expr | None, n_rows: int | None, _: Any
        ) -> Iterator[pl.DataFrame]:
            runs.append(None)
            rows = batch if with_columns is None else batch.select(with_columns)
            rows = rows if predicate is None else rows.filter(predicate)
            yield rows if n_rows is None else rows.head(n_rows)

        return register_io_source(_scan, schema=batch.schema), runs

    return _build


@pytest.fixture
def measure_write(
    delta_root: Path, monkeypatch: pytest.MonkeyPatch, counted_step: StepFactory
) -> Callable[[_WriteForm], _WriteWork]:
    """Seed the table of a write form, then run its write once and count the work done."""

    def _measure(form: _WriteForm) -> _WriteWork:
        writer = make_polars_writer(delta_root, missing_table_policy=MissingTablePolicy.CREATE)
        writer.write(_BATCH.lazy(), form.seed, RunDateParams(run_date=date(2026, 1, 1)))
        frame, runs = counted_step(form.batch)
        opens = 0
        open_table = DeltaTable.__init__

        def _counting_open(table: DeltaTable, *args: Any, **kwargs: Any) -> None:
            nonlocal opens
            opens += 1
            open_table(table, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(DeltaTable, "__init__", _counting_open)
            writer.write(frame, form.spec, RunDateParams(run_date=date(2026, 1, 2)))
        return _WriteWork(plan_runs=len(runs), delta_opens=opens)

    return _measure


class TestStepPlanRuns:
    @pytest.mark.parametrize("form", _WRITE_FORMS.values(), ids=_WRITE_FORMS.keys())
    def test_the_step_plan_runs_once_per_write(
        self, form: _WriteForm, measure_write: Callable[[_WriteForm], _WriteWork]
    ) -> None:
        work = measure_write(form)

        assert work.plan_runs == 1

    def test_a_historify_refused_for_a_missing_table_never_runs_the_step_plan(
        self, delta_root: Path, counted_step: StepFactory
    ) -> None:
        frame, runs = counted_step(_BATCH)

        with pytest.raises(SchemaNotFoundError):
            make_polars_writer(delta_root).write(
                frame, _HISTORY, RunDateParams(run_date=date(2026, 1, 1))
            )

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
        partitioned: _WriteForm,
        unchecked: _WriteForm,
        measure_write: Callable[[_WriteForm], _WriteWork],
    ) -> None:
        opens = measure_write(partitioned).delta_opens

        assert opens == measure_write(unchecked).delta_opens
