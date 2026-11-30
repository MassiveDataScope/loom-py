"""How much work each Polars write form does: plan runs and Delta table opens.

The step frame reads from a counting source, so every execution of the step
plan, whatever polars entry point runs it, is one count.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import DeltaTable, write_deltalake
from polars.io.plugins import register_io_source

from loom.etl import col
from loom.etl.declarative.expr._params import params as p
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import (
    AppendSpec,
    ReplaceBySpec,
    ReplacePartitionValuesSpec,
    ReplaceSpec,
    ReplaceWhereSpec,
    TargetSpec,
    UpdateSpec,
    UpsertSpec,
)
from loom.etl.declarative.target._history import HistorifyInputMode, HistorifySpec
from loom.etl.engines.polars import PolarsTargetWriter
from loom.etl.storage._config import MissingTablePolicy
from tests.unit.etl.engines.doubles import RunDateParams, table_path

_REF = TableRef("mart.orders")
_FIRST_RUN = RunDateParams(run_date=date(2026, 1, 1))
_SECOND_RUN = RunDateParams(run_date=date(2026, 1, 2))
_BATCH = pl.DataFrame({"id": [1, 2], "year": [2026, 2026], "team_id": [10, 20]})
_FLAGGED_BATCH = _BATCH.with_columns(pl.Series("_deleted", [False, True]))


def _history(partition_scope: tuple[str, ...] | None) -> HistorifySpec:
    return HistorifySpec(
        table_ref=_REF,
        keys=("id",),
        effective_date=p.run_date,
        mode=HistorifyInputMode.SNAPSHOT,
        track=("team_id",),
        partition_scope=partition_scope,
    )


def _seed_partitioned_table(writer: PolarsTargetWriter, root: Path, spec: TargetSpec) -> None:
    write_deltalake(str(table_path(root, _REF)), _BATCH, mode="overwrite", partition_by=["year"])


def _seed_history(writer: PolarsTargetWriter, root: Path, spec: TargetSpec) -> None:
    writer.write(_BATCH.lazy(), spec, _FIRST_RUN)


@dataclass(frozen=True)
class _WriteForm:
    """A write form, the batch its step returns, and how its target table is seeded."""

    spec: TargetSpec
    batch: pl.DataFrame = field(default_factory=_BATCH.clone)
    seed: Callable[[PolarsTargetWriter, Path, TargetSpec], None] = _seed_partitioned_table


_REPLACE_BY = ReplaceBySpec(table_ref=_REF, columns=("year",))
_REPLACE_PARTITIONS = replace(_REPLACE_BY, partitioned=True)
_REPLACE_WHERE = ReplaceWhereSpec(table_ref=_REF, replace_predicate=col("year") == p.run_date.year)
_REPLACE_PARTITION_VALUES = ReplacePartitionValuesSpec(
    table_ref=_REF, values=(("year", p.run_date.year),)
)
_UPSERT = UpsertSpec(table_ref=_REF, declared_keys=("id",))

_WRITE_FORMS = {
    "append": _WriteForm(AppendSpec(table_ref=_REF)),
    "replace": _WriteForm(ReplaceSpec(table_ref=_REF)),
    "replace_where": _WriteForm(_REPLACE_WHERE),
    "replace_partitions_columns": _WriteForm(_REPLACE_PARTITIONS),
    "replace_partitions_values": _WriteForm(_REPLACE_PARTITION_VALUES),
    "replace_by": _WriteForm(_REPLACE_BY),
    "replace_by_streaming": _WriteForm(replace(_REPLACE_BY, streaming=True)),
    "upsert": _WriteForm(_UPSERT),
    "update": _WriteForm(UpdateSpec(table_ref=_REF, declared_keys=("id",))),
    "upsert_delete_flag": _WriteForm(
        replace(_UPSERT, delete_flag="_deleted"), batch=_FLAGGED_BATCH
    ),
    "historify": _WriteForm(_history(None), seed=_seed_history),
    "historify_scoped": _WriteForm(_history(("year",)), seed=_seed_history),
}


class _CountingStep:
    """The lazy frame a step returns, counting each time polars executes its plan."""

    def __init__(self, batch: pl.DataFrame) -> None:
        self._batch = batch
        self.plan_runs = 0

    def frame(self) -> pl.LazyFrame:
        """The step's lazy frame over the counting source."""
        return register_io_source(self._scan, schema=self._batch.schema)

    def _scan(
        self,
        with_columns: list[str] | None,
        predicate: pl.Expr | None,
        n_rows: int | None,
        batch_size: int | None,
    ) -> Iterator[pl.DataFrame]:
        self.plan_runs += 1
        rows = self._batch if with_columns is None else self._batch.select(with_columns)
        rows = rows if predicate is None else rows.filter(predicate)
        yield rows if n_rows is None else rows.head(n_rows)


@dataclass(frozen=True, slots=True)
class _WriteWork:
    """The work one write did: step plan runs and Delta table opens."""

    plan_runs: int
    delta_opens: int


@pytest.fixture
def measure_write(
    delta_root: Path, monkeypatch: pytest.MonkeyPatch
) -> Callable[[_WriteForm], _WriteWork]:
    """Seed the target of a write form, then run its write once and count the work done."""

    def _measure(form: _WriteForm) -> _WriteWork:
        writer = PolarsTargetWriter(str(delta_root), missing_table_policy=MissingTablePolicy.CREATE)
        form.seed(writer, delta_root, form.spec)
        step = _CountingStep(form.batch)
        opens = 0
        open_table = DeltaTable.__init__

        def _counting_open(table: DeltaTable, *args: Any, **kwargs: Any) -> None:
            nonlocal opens
            opens += 1
            open_table(table, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(DeltaTable, "__init__", _counting_open)
            writer.write(step.frame(), form.spec, _SECOND_RUN)
        return _WriteWork(plan_runs=step.plan_runs, delta_opens=opens)

    return _measure


class TestStepPlanRuns:
    @pytest.mark.parametrize("form", _WRITE_FORMS.values(), ids=_WRITE_FORMS.keys())
    def test_the_step_plan_runs_once_per_write(
        self, form: _WriteForm, measure_write: Callable[[_WriteForm], _WriteWork]
    ) -> None:
        work = measure_write(form)

        assert work.plan_runs == 1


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
