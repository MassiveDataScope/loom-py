"""Checkpoint cleaners."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Protocol, runtime_checkable

import fsspec.core

from loom.etl.checkpoint._options import CheckpointOptions
from loom.etl.event import EtlEvent, EtlKey

_log = logging.getLogger(__name__)


@runtime_checkable
class TempCleaner(Protocol):
    """Protocol for deleting checkpoint trees."""

    def delete_tree(self, path: str) -> None:
        """Delete *path* recursively."""
        ...


class FsspecTempCleaner:
    """Delete checkpoint trees via fsspec (s3, gs, abfss, etc)."""

    def __init__(self, storage_options: Mapping[str, str] | None = None) -> None:
        self._storage_options = CheckpointOptions.from_storage(storage_options or {}).fsspec

    def delete_tree(self, path: str) -> None:
        """Remove *path* and its contents from cloud storage, best effort.

        A failure is logged as a warning and never raised: cleanup must not
        fail the run whose intermediates it removes.
        """
        try:
            fs, fpath = fsspec.core.url_to_fs(path, **self._storage_options)
            if fs.exists(fpath):
                fs.rm(fpath, recursive=True)
                _log.debug(EtlEvent.CHECKPOINT_CLEANED, extra={EtlKey.URI: path})
        except Exception as exc:
            _log.warning(
                EtlEvent.CHECKPOINT_CLEANUP_SKIPPED,
                extra={EtlKey.URI: path},
                exc_info=exc,
            )
