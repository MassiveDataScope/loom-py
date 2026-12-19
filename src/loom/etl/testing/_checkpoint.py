"""In-memory Polars backend for CheckpointStore, used by the step test runners."""

from __future__ import annotations

from typing import Any

import polars as pl

from loom.etl.engines.polars._checkpoint import (
    CheckpointAddress,
    FanInParts,
    PolarsCheckpointIO,
)


class InMemoryCheckpointIO:
    """Polars checkpoint backend holding collected frames in a dict.

    Keeps the checks of the Arrow IPC backend: only a ``LazyFrame`` is accepted,
    a fan-in step replaces only its own part, and the parts are read as one frame.
    Frames are collected at write time, so errors surface at the write like the
    real materialisation does.  It remembers the last intermediate written, so a
    runner can return what a step wrote without rebuilding scope paths.  Not
    thread-safe: one instance serves one runner.
    """

    def __init__(self) -> None:
        self._parts: dict[CheckpointAddress, dict[str | None, pl.DataFrame]] = {}
        self._last: CheckpointAddress | None = None

    def probe(self, name: str, base: str) -> pl.LazyFrame | None:
        """Return the parts stored for *name* under *base*, or ``None``."""
        return self._read(CheckpointAddress(name, base))

    def probe_last(self) -> pl.LazyFrame | None:
        """Return the intermediate of the last :meth:`write`, or ``None`` before any."""
        return None if self._last is None else self._read(self._last)

    def write(self, name: str, base: str, data: Any, *, writer: str | None) -> None:
        """Store *data* for *name* under *base*, as the part of *writer* in fan-in mode."""
        address = CheckpointAddress(name, base)
        part = {writer: PolarsCheckpointIO.require_lazy(data).collect()}
        kept = {} if writer is None else self._parts.get(address, {})
        self._parts[address] = kept | part
        self._last = address

    def _read(self, address: CheckpointAddress) -> pl.LazyFrame | None:
        parts = self._parts.get(address)
        if not parts:
            return None
        return FanInParts(address.name, [part.lazy() for part in parts.values()]).union()
