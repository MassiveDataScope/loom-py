"""Shared doubles for Polars backend tests."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import DeltaTable, write_deltalake
from polars.io.plugins import register_io_source

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.engines.polars._writer import PolarsTargetWriter
from loom.etl.storage._config import MissingTablePolicy
from tests.unit.etl.doubles import lake
from tests.unit.etl.engines.doubles import table_path


def read_delta_table(root: Path, ref: str) -> pl.DataFrame:
    path = table_path(root, TableRef(ref))
    return pl.scan_delta(str(path)).collect()


def seed_delta_table(root: Path, ref: str, data: pl.DataFrame) -> None:
    path = table_path(root, TableRef(ref))
    path.mkdir(parents=True, exist_ok=True)
    write_deltalake(str(path), data, mode="overwrite")


def make_polars_writer(
    root: Path,
    *,
    missing_table_policy: MissingTablePolicy = MissingTablePolicy.SCHEMA_MODE,
) -> PolarsTargetWriter:
    return PolarsTargetWriter(lake(root), missing_table_policy=missing_table_policy)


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
