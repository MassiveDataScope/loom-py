"""The columns, predicate, and row budget Polars requests from an IO scan."""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl


@dataclass(frozen=True, slots=True)
class ScanRequest:
    """Describe the shaping and raw-row cap for one Polars IO scan."""

    with_columns: list[str] | None
    predicate: pl.Expr | None
    n_rows: int | None

    def row_budget(self, spec_limit: int | None) -> int | None:
        """Return the smaller of the configured and requested raw-row limits."""
        if spec_limit is None:
            return self.n_rows
        return min(spec_limit, self.n_rows) if self.n_rows is not None else spec_limit

    def shape(self, frame: pl.DataFrame) -> pl.DataFrame:
        """Filter an aligned batch, then keep the requested columns."""
        if self.predicate is not None:
            frame = frame.filter(self.predicate)
        if self.with_columns:
            present = [column for column in self.with_columns if column in frame.columns]
            return frame.select(present) if present else frame.clear()
        return frame
