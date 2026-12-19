"""Polars Arrow IPC backend for CheckpointStore."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import fsspec.core
import polars as pl

from loom.core.errors import InvalidType
from loom.etl._uri import is_cloud_path, join_uri
from loom.etl.checkpoint._fan_in import FanInColumns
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

    def file(self, writer: str | None) -> str:
        """The file *writer* keeps its part in, or the only file when there is no writer."""
        if writer is None:
            return join_uri(self.base, f"{self.name}.arrow")
        return join_uri(self.base, self.name, f"{writer}.arrow")


class PolarsCheckpointIO:
    """Polars Arrow IPC backend with atomic write-then-rename."""

    def __init__(self, storage_options: dict[str, str]) -> None:
        self._options = CheckpointOptions.from_storage(storage_options)

    def probe(self, name: str, base: str, *, writer: str | None) -> pl.LazyFrame | None:
        """Return a LazyFrame scanning the file of *writer*, or None if absent."""
        uri = CheckpointAddress(name, base).file(writer)
        fs, path = fsspec.core.url_to_fs(uri, **self._options.fsspec)
        found = fs.exists(path)
        event = EtlEvent.CHECKPOINT_HIT if found else EtlEvent.CHECKPOINT_MISSED
        _log.info(event, extra={EtlKey.CHECKPOINT: name, EtlKey.URI: uri})
        if not found:
            return None
        kwargs: dict[str, Any] = {"memory_map": not is_cloud_path(base)}
        read_opts = self._options.object_store_read
        if read_opts:
            kwargs["storage_options"] = read_opts
        return pl.scan_ipc(uri, **kwargs)

    def union(self, name: str, parts: Sequence[pl.LazyFrame]) -> pl.LazyFrame:
        """Every row of *parts* with every column, null in the rows of a part without it.

        A column without any value in a part has no type there and takes the one
        of the others.

        Raises:
            InvalidType: When two parts give one column different types.
        """
        schemas = [
            {column: dtype for column, dtype in part.collect_schema().items() if dtype != pl.Null}
            for part in parts
        ]
        FanInColumns(name, schemas).require_one_type_each()
        return pl.concat(parts, how="diagonal_relaxed")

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
