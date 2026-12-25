"""Unit tests for what each history transform resolves from its spec."""

from __future__ import annotations

import re
from datetime import date

import pytest

pytest.importorskip("polars")

import polars as pl  # noqa: E402

from loom.etl.declarative.expr._params import ParamExpr, params  # noqa: E402
from loom.etl.declarative.expr._refs import TableRef  # noqa: E402
from loom.etl.declarative.target._history import (  # noqa: E402
    HistorifyInputMode,
    HistorifyKeyConflictError,
    HistorifySpec,
)
from loom.etl.engines._historify import SnapshotHistory  # noqa: E402
from loom.etl.engines.polars._historify import PolarsHistorifyOps  # noqa: E402


def _spec(
    *,
    mode: HistorifyInputMode = HistorifyInputMode.SNAPSHOT,
    effective_date: str | ParamExpr = "run_date",
    track: tuple[str, ...] | None = None,
    delete_marker: str | None = None,
) -> HistorifySpec:
    return HistorifySpec(
        table_ref=TableRef("t"),
        keys=("id",),
        effective_date=effective_date,
        mode=mode,
        track=track,
        delete_marker=delete_marker,
    )


class TestSnapshotEffectiveDate:
    def test_snapshot_literal_string(self) -> None:
        spec = _spec(effective_date="snapshot_date")
        history = SnapshotHistory.from_spec(PolarsHistorifyOps(), spec, object())
        assert history.effective_date == "snapshot_date"

    def test_snapshot_param_expr(self) -> None:
        class Params:
            run_date = date(2024, 1, 1)

        spec = _spec(effective_date=params.run_date)
        history = SnapshotHistory.from_spec(PolarsHistorifyOps(), spec, Params())
        assert history.effective_date == date(2024, 1, 1)


class TestTrackedColumns:
    @pytest.mark.parametrize(
        ("spec", "row"),
        [
            (_spec(track=("a", "b")), {"id": 1, "a": 1, "b": 1, "c": 1}),
            (_spec(), {"id": 1, "valid_from": 1, "valid_to": 1, "a": 1, "b": 1}),
            (_spec(delete_marker="gone"), {"id": 1, "a": 1, "b": 1, "gone": False}),
        ],
        ids=["explicit_track", "auto_excludes_boundaries", "auto_excludes_delete_marker"],
    )
    def test_duplicates_are_judged_on_keys_and_tracked_columns(
        self, spec: HistorifySpec, row: dict[str, object]
    ) -> None:
        frame = pl.DataFrame([row, row])
        history = SnapshotHistory.from_spec(PolarsHistorifyOps(), spec, object())

        with pytest.raises(HistorifyKeyConflictError, match=re.escape("['id', 'a', 'b']")):
            history.apply(frame, None)
