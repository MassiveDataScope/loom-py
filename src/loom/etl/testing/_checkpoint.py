"""In-memory Polars backend for CheckpointStore, used by the step test runners."""

from __future__ import annotations

from typing import Any

import polars as pl

from loom.etl.engines.polars._checkpoint import CheckpointAddress, PolarsCheckpointIO


class InMemoryCheckpointIO(PolarsCheckpointIO):
    """Polars checkpoint backend holding collected frames in a dict.

    Keeps the checks of the Arrow IPC backend: only a ``LazyFrame`` is accepted,
    a fan-in step replaces only its own part, and the parts are read as one frame.
    Frames are collected at write time, so errors surface at the write like the
    real materialisation does.  It remembers the last intermediate written, so a
    runner can return what a step wrote without rebuilding scope paths.  Not
    thread-safe: one instance serves one runner.
    """

    def __init__(self) -> None:
        super().__init__({})
        self._parts: dict[CheckpointAddress, dict[str | None, pl.DataFrame]] = {}
        self._last: CheckpointAddress | None = None

    def probe(self, name: str, base: str, *, writer: str | None) -> pl.LazyFrame | None:
        """Return the part of *writer*, or ``None``.

        Without a writer it returns every part stored, because a step run on its own
        does not know which steps of its pipeline write the intermediate.
        """
        address = CheckpointAddress(name, base)
        if writer is None:
            return self._read(address)
        part = self._parts.get(address, {}).get(writer)
        return None if part is None else part.lazy()

    def probe_last(self) -> pl.LazyFrame | None:
        """Return the intermediate of the last :meth:`write`, or ``None`` before any."""
        return None if self._last is None else self._read(self._last)

    def write(self, name: str, base: str, data: Any, *, writer: str | None) -> None:
        """Store *data* for *name* under *base*, as the part of *writer* in fan-in mode."""
        address = CheckpointAddress(name, base)
        part = {writer: self.require_lazy(data).collect()}
        kept = {} if writer is None else self._parts.get(address, {})
        self._parts[address] = kept | part
        self._last = address

    def _read(self, address: CheckpointAddress) -> pl.LazyFrame | None:
        parts = self._parts.get(address)
        if not parts:
            return None
        return self.union(address.name, [part.lazy() for part in parts.values()])
