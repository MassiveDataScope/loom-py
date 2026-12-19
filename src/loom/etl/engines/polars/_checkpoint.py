"""Polars Arrow IPC backend for CheckpointStore."""

from __future__ import annotations

import logging
import threading
import uuid
from dataclasses import dataclass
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
    def key(self) -> str:
        """The key identifying the intermediate within one backend."""
        return f"{self.base}/{self.name}"

    @property
    def single(self) -> str:
        """The file of an intermediate written by one step."""
        return join_uri(self.base, f"{self.name}.arrow")

    @property
    def parts(self) -> str:
        """The glob matching every part of a fan-in intermediate."""
        return join_uri(self.base, self.name, "*.arrow")

    def new_part(self) -> str:
        """A new file, named at random, for one part of a fan-in intermediate."""
        return join_uri(self.base, self.name, f"{uuid.uuid4().hex}.arrow")


class FanInFrames:
    """The frames a Polars backend accepts, aligned per intermediate to its first write.

    Not thread-safe: a backend shared between threads guards it with a lock.
    """

    def __init__(self) -> None:
        self._schemas: dict[str, pl.Schema] = {}

    def admit(self, key: str, data: Any, *, append: bool) -> pl.LazyFrame:
        """Return *data* ready to write for *key*.

        The first frame of a *key* fixes its schema.  A later appended frame is
        cast to it: a missing column is null and an extra one is dropped.

        Raises:
            InvalidType: When *data* is not a :class:`polars.LazyFrame`.
        """
        if not isinstance(data, pl.LazyFrame):
            raise InvalidType(
                f"Polars backend expects polars.LazyFrame, got {type(data).__qualname__!r}. "
                "Verify that CheckpointStore was constructed without a SparkSession."
            )
        existing = self._schemas.get(key)
        if existing is None:
            self._schemas[key] = data.collect_schema()
            return data
        if not append:
            return data
        columns = data.collect_schema().names()
        return data.select(
            pl.col(name).cast(dtype, strict=False).alias(name)
            if name in columns
            else pl.lit(None).cast(dtype).alias(name)
            for name, dtype in existing.items()
        )


class PolarsCheckpointIO:
    """Polars Arrow IPC backend with atomic write-then-rename."""

    def __init__(self, storage_options: dict[str, str]) -> None:
        self._options = CheckpointOptions.from_storage(storage_options)
        self._frames = FanInFrames()
        self._lock = threading.Lock()

    def probe(self, name: str, base: str) -> Any | None:
        """Return LazyFrame scanning *name* under *base*, or None if absent."""
        scan_path = self._find_arrow(name, base)
        if scan_path is None:
            _log.info(EtlEvent.CHECKPOINT_MISSED, extra={EtlKey.CHECKPOINT: name, EtlKey.URI: base})
            return None
        kwargs: dict[str, Any] = {"memory_map": not is_cloud_path(base)}
        read_opts = self._options.object_store_read
        if read_opts:
            kwargs["storage_options"] = read_opts
        _log.info(EtlEvent.CHECKPOINT_HIT, extra={EtlKey.CHECKPOINT: name, EtlKey.URI: scan_path})
        return pl.scan_ipc(scan_path, **kwargs)

    def write(self, name: str, base: str, data: Any, *, append: bool) -> None:
        """Sink *data* as Arrow IPC atomically (write-then-rename)."""
        address = CheckpointAddress(name, base)
        with self._lock:
            frame = self._frames.admit(address.key, data, append=append)
        final = address.new_part() if append else address.single
        self._write_atomic(frame, final)
        _log.info(EtlEvent.CHECKPOINT_WRITTEN, extra={EtlKey.CHECKPOINT: name, EtlKey.URI: final})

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

    def _find_arrow(self, name: str, base: str) -> str | None:
        """Return scan path for *name* under *base*, or None if absent."""
        fs, stored_base = fsspec.core.url_to_fs(base, **self._options.fsspec)
        address, stored = CheckpointAddress(name, base), CheckpointAddress(name, stored_base)
        if fs.exists(stored.single):
            return address.single
        if fs.exists(join_uri(stored_base, name)) and fs.glob(stored.parts):
            return address.parts
        return None
