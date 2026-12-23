"""Temp cleaners."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Protocol, runtime_checkable

from loom.etl.event import ETLEvent, ETLKey
from loom.etl.temp._options import TempOptions

_log = logging.getLogger(__name__)


@runtime_checkable
class TempCleaner(Protocol):
    """Protocol for deleting temp trees."""

    def delete_tree(self, path: str) -> None:
        """Delete *path* recursively. ``TempStore`` logs what this raises."""
        ...


class FsspecTempCleaner:
    """Delete temp trees via fsspec (s3, gs, abfss, etc)."""

    def __init__(self, storage_options: Mapping[str, str] | None = None) -> None:
        self._options = TempOptions.from_storage(storage_options or {})

    def delete_tree(self, path: str) -> None:
        """Remove *path* and its contents from cloud storage, if it exists."""
        fs, fpath = self._options.open(path)
        if fs.exists(fpath):
            fs.rm(fpath, recursive=True)
            _log.debug(ETLEvent.TEMP_CLEANED, extra={ETLKey.URI: path})
