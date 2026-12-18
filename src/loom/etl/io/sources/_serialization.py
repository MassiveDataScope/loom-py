"""Per-document degradation accounting for Mongo value serialization."""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, field

from loom.etl.event import EtlEvent, EtlKey

_log = logging.getLogger(__name__)

_FAILURE_WARNINGS_LIMIT = 10


@dataclass(slots=True)
class SerializationStats:
    failures: int = 0
    refused_values: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record(self) -> int:
        with self._lock:
            self.failures += 1
            return self.failures

    def record_refused(self, count: int) -> None:
        with self._lock:
            self.refused_values += count


_serialization_stats = SerializationStats()


def _record_serialization_failure(exc: BaseException, value: object) -> None:
    count = _serialization_stats.record()
    log = _log.warning if count <= _FAILURE_WARNINGS_LIMIT else _log.debug
    log(
        EtlEvent.SOURCE_VALUE_UNSERIALISABLE,
        extra={EtlKey.VALUE_TYPE: type(value).__name__},
        exc_info=exc,
    )
