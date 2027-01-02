"""ClickHouse implementation of the streaming table sink."""

from __future__ import annotations

import logging
import math
from collections.abc import Sequence
from time import monotonic
from typing import Any
from uuid import uuid4

import msgspec

from loom.connections.clickhouse.client import build_clickhouse_client
from loom.core.connections import ClickHouseConnection
from loom.core.log_names import LogField
from loom.core.tracing import generate_trace_id
from loom.streaming.event import StreamingEvent, StreamingKey
from loom.streaming.nodes._table.common import (
    ClickHouseSinkConfig,
    _BufferFill,
    _column_names,
    _set_column_values,
)

_log = logging.getLogger(__name__)


def _to_ch_row(item: Any, column_names: list[str], target: str) -> list[Any]:
    """Return *item*'s values for *column_names*, in order, for a ``clickhouse-connect`` insert.

    The values come from :func:`_set_column_values`, which refuses an ``UNSET``
    value and converts the others as core converts a column value. They then
    get the minimal coercions ClickHouse native types require:

    - ``bool``      → ``int`` (ClickHouse ``UInt8`` expects 0/1, not ``True``/``False``)
    - ``dict``      → JSON text from ``msgspec.json``, keys sorted (no universal
      Map type in CH); a struct arrives here as a dict, and a ``datetime`` or
      ``Decimal`` inside it is encoded as an ISO-8601 or decimal string

    All other values (``str``, ``int``, ``float``, ``datetime``, ``date``,
    ``Decimal``, ``UUID``, ``list``, ``None``) are passed through unchanged, a
    ``list`` as it arrives, its structs already turned into dicts;
    ``clickhouse-connect`` writes a ``Date`` column from ``date`` objects only.
    """
    result: list[Any] = []
    for value in _set_column_values(item, column_names, target):
        if isinstance(value, bool):
            result.append(int(value))
        elif isinstance(value, dict):
            result.append(msgspec.json.encode(value, order="sorted").decode())
        else:
            result.append(value)
    return result


def _bounded(settings: ClickHouseSinkConfig) -> ClickHouseConnection:
    """Apply ``insert_timeout`` to a connection that declares no timeout of its own."""
    connection = settings.connection
    declares = connection.connect_timeout is not None or connection.read_timeout is not None
    if settings.insert_timeout is None or declares:
        return connection
    seconds = max(1, math.ceil(settings.insert_timeout))
    return msgspec.structs.replace(connection, connect_timeout=seconds, read_timeout=seconds)


class _ClickHouseTablePartition:
    """Bulk-insert epoch batches into ClickHouse via ``clickhouse-connect``.

    Uses the native HTTP/2 client — no SQLAlchemy, no async bridge required.
    The buffer and flush policy mirror :class:`_DeltaTablePartition`: data
    accumulates in memory and is flushed as a single ``INSERT`` when any
    of the configured thresholds is reached.

    **Column-oriented buffer layout** — the internal buffer is a list of
    *column* lists rather than a list of *row* lists::

        buffer = [
            [col0_row0, col0_row1, ...],   # one list per column
            [col1_row0, col1_row1, ...],
            ...
        ]

    This matches the ``column_oriented=True`` path in ``clickhouse-connect``,
    which skips the internal ``pivot()`` transposition and sends the data
    directly when the batch fits in a single network block (the common case).

    ``list[str]`` and other collection fields are handled by the native
    ClickHouse protocol without JSON serialisation workarounds.

    Args:
        settings:     Resolved ClickHouse sink config.
        payload_type: Struct type whose fields define the column layout.

    Raises:
        ImportError: If ``clickhouse-connect`` is not installed.
    """

    def __init__(
        self,
        settings: ClickHouseSinkConfig,
        payload_type: type[Any],
    ) -> None:
        self._client = build_clickhouse_client(_bounded(settings))
        self._table = settings.table
        self._target = f"ClickHouse table {settings.table!r}"
        self._column_names = _column_names(payload_type)
        self._buffer: list[list[Any]] = [[] for _ in self._column_names]
        self._fill = _BufferFill(settings.buffer_policy)
        self._closed = False

    def write_batch(self, items: Sequence[Any]) -> int:
        """Buffer items and flush to ClickHouse when a threshold is reached.

        Args:
            items: Struct instances to write; an empty batch is a tick that
                checks the age threshold.

        Returns:
            How many buffered items this call inserted into ClickHouse.
        """
        if not items:
            return self.flush() if self._fill.is_due() else 0
        durable = 0
        for item in items:
            row = _to_ch_row(item, self._column_names, self._target)
            self._fill.add(sum(len(str(v)) for v in row))
            for col_idx, value in enumerate(row):
                self._buffer[col_idx].append(value)
            if self._fill.is_due():
                durable += self.flush()
        return durable

    def close(self) -> int:
        """Flush remaining buffer and close the ClickHouse client.

        Returns:
            How many buffered items the final flush inserted into ClickHouse.
        """
        if self._closed:
            return 0
        self._closed = True
        try:
            return self.flush()
        finally:
            self._client.close()

    def flush(self) -> int:
        """Insert everything buffered.

        Returns:
            How many buffered items this call inserted into ClickHouse.
        """
        if not self._fill.records:
            return 0
        n = self._fill.records
        columns = self._buffer
        self._buffer = [[] for _ in self._column_names]
        self._fill.clear()
        trace_id = generate_trace_id()
        correlation_id = uuid4().hex
        t0 = monotonic()
        try:
            self._client.insert(
                self._table,
                columns,
                column_names=self._column_names,
                column_oriented=True,
            )
        except Exception:
            _log.error(
                StreamingEvent.SINK_FLUSH_FAILED,
                extra={StreamingKey.TARGET: self._table, StreamingKey.RECORDS: n},
            )
            raise
        _log.info(
            StreamingEvent.SINK_FLUSHED,
            extra={
                LogField.TRACE_ID: trace_id,
                LogField.CORRELATION_ID: correlation_id,
                StreamingKey.TARGET: self._table,
                StreamingKey.RECORDS: n,
                LogField.DURATION_MS: round((monotonic() - t0) * 1000, 1),
            },
        )
        return n
