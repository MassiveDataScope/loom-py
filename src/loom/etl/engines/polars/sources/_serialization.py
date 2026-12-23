"""Per-document degradation accounting for Mongo value serialization."""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, field

from loom.etl.event import ETLEvent, ETLKey

_log = logging.getLogger(__name__)

_FAILURE_WARNINGS_LIMIT = 10


@dataclass(slots=True)
class SerializationStats:
    failures: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record(self, exc: BaseException, value: object) -> None:
        """Count a value that could not be serialised, and log it."""
        with self._lock:
            self.failures += 1
            count = self.failures
        log = _log.warning if count <= _FAILURE_WARNINGS_LIMIT else _log.debug
        log(
            ETLEvent.SOURCE_VALUE_UNSERIALISABLE,
            extra={ETLKey.VALUE_TYPE: type(value).__name__},
            exc_info=exc,
        )


_serialization_stats = SerializationStats()
