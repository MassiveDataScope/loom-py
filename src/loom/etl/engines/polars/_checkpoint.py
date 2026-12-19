"""Polars Arrow IPC backend for CheckpointStore."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import PurePath
from typing import Any

import fsspec.core
import polars as pl

from loom.core.errors import InvalidType
from loom.etl._uri import is_cloud_path, join_uri
from loom.etl.checkpoint._options import CheckpointOptions
from loom.etl.event import EtlEvent, EtlKey

_log = logging.getLogger(__name__)
_WRITING = ".writing"


@dataclass(frozen=True, slots=True)
class CheckpointAddress:
    """Where the intermediate *name* lives under the scope folder *base*, as Arrow files.

    Args:
        name: Logical intermediate name.
        base: Scope-level base folder.
    """

    name: str
    base: str

    @property
    def single(self) -> str:
        """The file of an intermediate written by one step."""
        return join_uri(self.base, f"{self.name}.arrow")

    @property
    def parts(self) -> str:
        """The glob matching the part of every writer of a fan-in intermediate."""
        return join_uri(self.base, self.name, "*.arrow")

    def file(self, writer: str | None) -> str:
        """The file *writer* keeps its part in, or the only file when there is no writer."""
        if writer is None:
            return self.single
        return join_uri(self.base, self.name, f"{writer}.arrow")


@dataclass(frozen=True, slots=True)
class FanInParts:
    """The parts the writers of one fan-in intermediate left, in a stable order.

    Args:
        name: Logical intermediate name.
        frames: One frame for each writer.
    """

    name: str
    frames: Sequence[pl.LazyFrame]

    def union(self) -> pl.LazyFrame:
        """Every row with every column; a column that a part lacks is null in its rows.

        Raises:
            InvalidType: When two parts give one column different types.
        """
        types: dict[str, pl.DataType] = {}
        for frame in self.frames:
            for column, dtype in frame.collect_schema().items():
                known = types.setdefault(column, dtype)
                if known == pl.Null:
                    types[column] = dtype
                elif dtype not in (known, pl.Null):
                    raise InvalidType(
                        f"The writers of IntoTemp({self.name!r}) give column {column!r} "
                        f"different types: {known} and {dtype}. Cast it in one of the steps."
                    )
        return pl.concat(self.frames, how="diagonal_relaxed")


class PolarsCheckpointIO:
    """Polars Arrow IPC backend with atomic write-then-rename."""

    def __init__(self, storage_options: dict[str, str]) -> None:
        self._options = CheckpointOptions.from_storage(storage_options)

    def probe(self, name: str, base: str) -> Any | None:
        """Return LazyFrame scanning *name* under *base*, or None if absent."""
        files = self._find_files(name, base)
        if not files:
            _log.info(EtlEvent.CHECKPOINT_MISSED, extra={EtlKey.CHECKPOINT: name, EtlKey.URI: base})
            return None
        kwargs: dict[str, Any] = {"memory_map": not is_cloud_path(base)}
        read_opts = self._options.object_store_read
        if read_opts:
            kwargs["storage_options"] = read_opts
        _log.info(EtlEvent.CHECKPOINT_HIT, extra={EtlKey.CHECKPOINT: name, EtlKey.URI: base})
        frames = [pl.scan_ipc(file, **kwargs) for file in files]
        return frames[0] if len(frames) == 1 else FanInParts(name, frames).union()

    def write(self, name: str, base: str, data: Any, *, writer: str | None) -> None:
        """Sink *data* as Arrow IPC atomically (write-then-rename)."""
        frame = self.require_lazy(data)
        final = CheckpointAddress(name, base).file(writer)
        self._write_atomic(frame, final)
        _log.info(EtlEvent.CHECKPOINT_WRITTEN, extra={EtlKey.CHECKPOINT: name, EtlKey.URI: final})

    @staticmethod
    def require_lazy(data: Any) -> pl.LazyFrame:
        """Return *data* as the frame type this backend stores.

        Raises:
            InvalidType: When *data* is not a :class:`polars.LazyFrame`.
        """
        if not isinstance(data, pl.LazyFrame):
            raise InvalidType(
                f"Polars backend expects polars.LazyFrame, got {type(data).__qualname__!r}. "
                "Verify that CheckpointStore was constructed without a SparkSession."
            )
        return data

    def _write_atomic(self, frame: pl.LazyFrame, final: str) -> None:
        """Write *frame* to a temp object, then rename it to *final*.

        ``sink_ipc`` writes the temp object through object_store and the rename is
        a server-side copy through fsspec, so the declared encryption has to reach
        both: otherwise the surviving object lands with the bucket default key.
        """
        tmp = f"{final}{_WRITING}"
        fs, p = fsspec.core.url_to_fs(tmp, **self._options.fsspec)
        fs.makedirs(fs._parent(p), exist_ok=True)
        object_store = self._options.object_store
        kwargs: dict[str, Any] = {"storage_options": object_store} if object_store else {}
        frame.sink_ipc(tmp, **kwargs)
        fs.rename(p, p.removesuffix(_WRITING))

    def _find_files(self, name: str, base: str) -> list[str]:
        """The files of *name* under *base*, sorted; empty when it was never written."""
        fs, stored_base = fsspec.core.url_to_fs(base, **self._options.fsspec)
        address, stored = CheckpointAddress(name, base), CheckpointAddress(name, stored_base)
        if fs.exists(stored.single):
            return [address.single]
        if not fs.exists(join_uri(stored_base, name)):
            return []
        writers = (PurePath(part).stem for part in fs.glob(stored.parts))
        return [address.file(writer) for writer in sorted(writers)]
