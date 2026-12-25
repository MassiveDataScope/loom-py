"""Shared doubles for Polars backend tests."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import polars as pl
import pytest
from deltalake import DeltaTable
from polars.io.plugins import register_io_source


class RecordedStep:
    """A step frame over *batch* that records how many times polars runs its plan.

    Relies on polars' unstable ``register_io_source``: polars calls the source once
    each time it executes a plan that reads it, whatever entry point runs the plan.
    """

    def __init__(self, batch: pl.DataFrame) -> None:
        self.runs = 0
        self._batch = batch
        self.frame = register_io_source(self._scan, schema=batch.schema)

    def _scan(self, *_: Any) -> Iterator[pl.DataFrame]:
        self.runs += 1
        yield self._batch


class DeltaOpens:
    """Records how many Delta tables are opened while installed on ``DeltaTable``."""

    def __init__(self, patch: pytest.MonkeyPatch) -> None:
        self.count = 0
        open_table = DeltaTable.__init__

        def _recording_open(table: DeltaTable, *args: Any, **kwargs: Any) -> None:
            self.count += 1
            open_table(table, *args, **kwargs)

        patch.setattr(DeltaTable, "__init__", _recording_open)
