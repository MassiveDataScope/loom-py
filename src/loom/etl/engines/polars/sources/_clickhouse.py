"""ClickHouse source reader."""

from __future__ import annotations

import logging
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Any

import polars as pl

from loom.core.errors import InternalError, InvalidType, InvalidValue
from loom.core.log_names import LogField
from loom.core.observability.span import elapsed_ms

try:
    import pyarrow as _pa
except ImportError:
    _pa = None  # type: ignore[assignment]

from loom.core.connections import ClickHouseConnection
from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
from loom.etl.declarative.source._specs import ClickHouseSourceSpec
from loom.etl.engines.polars._clickhouse_connection import ClickHouseAccess
from loom.etl.engines.polars._declared_read import PolarsDeclaredRead
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.ports.contracts import ClientCommandExecutor, SourceReader

_log = logging.getLogger(__name__)


class ClickHousePredicateDialect(SqlPredicateDialect):
    """Render SQL predicates with ClickHouse date and datetime literals."""

    @classmethod
    def literal(cls, value: object) -> str:
        if isinstance(value, datetime):
            value_utc = value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
            timestamp = value_utc.strftime("%Y-%m-%d %H:%M:%S")
            return f"toDateTime64('{timestamp}', 3, 'UTC')"
        if isinstance(value, date):
            return f"toDate('{value.isoformat()}')"
        return super().literal(value)


class ClickHouseSourceReader(SourceReader, ClientCommandExecutor):
    """Read ClickHouse sources and execute client commands via clickhouse-connect.

    Implements both :class:`~loom.etl.ports.contracts.SourceReader` (DataFrame
    reads) and :class:`~loom.etl.ports.contracts.ClientCommandExecutor`
    (side-effect commands), so one instance can serve as both ``reader`` and
    ``client_executor`` in :class:`~loom.etl.runner.ETLRunner` — reusing a single
    connection for both roles.

    Args:
        url:        ClickHouse DSN, e.g. ``clickhouse://host:8123/default``; a
                    shortcut for ``connection=ClickHouseConnection(url=url)``.
        connection: The ``storage.clickhouse`` connection: DSN, credentials and
                    bounds.  Mutually exclusive with *url*.
        client:     Pre-built ``clickhouse_connect`` client.  Takes precedence
                    over *url* and *connection*.  Use for testing or when the
                    client is managed externally.

    Raises:
        InvalidValue: When both *url* and *connection* are given.
    """

    def __init__(
        self,
        url: str | None = None,
        *,
        connection: ClickHouseConnection | None = None,
        client: Any | None = None,
    ) -> None:
        self._access = ClickHouseAccess(url, connection, client, owner="ClickHouseSourceReader")

    def read(self, spec: Any, params_instance: Any, /) -> pl.LazyFrame:
        """Execute the ClickHouse source query and return a lazy Polars frame.

        Materializes the full result via ``query_arrow()`` (or ``query_df()``
        as a pandas fallback). Use :meth:`read_streaming` for very large
        result sets that would not fit in memory.

        Args:
            spec: Compiled ClickHouse source specification.
            params_instance: Concrete params for current run.

        Returns:
            Lazy Polars frame with the query result.
        """
        client = self._access.open()
        query = self._build_query(spec, params_instance)
        self._log_query_start(spec)
        started = time.perf_counter()
        frame, rows = self._query_to_frame(client, query)
        _log.info(
            ETLEvent.SOURCE_READ_COMPLETED,
            extra={
                ETLKey.TABLE: spec.table_ref.ref,
                ETLKey.ROWS: rows,
                LogField.DURATION_MS: elapsed_ms(started),
            },
        )
        return PolarsDeclaredRead(schema=spec.read_schema).apply(frame)

    def read_streaming(self, spec: Any, params_instance: Any, /) -> pl.LazyFrame:
        """Stream the ClickHouse query result through a temporary IPC file.

        Uses ``clickhouse_connect``'s ``query_arrow_stream()`` to pull the
        result batch-by-batch. Each Arrow batch is appended to a temporary
        IPC file, and the returned ``pl.LazyFrame`` is a ``pl.scan_ipc(...)``
        over that file. Downstream ``collect(engine="streaming")`` then
        consumes the file incrementally, capping peak RAM at roughly one
        Arrow batch. Required for sources that emit millions of rows where
        a full ``query_arrow()`` would exhaust memory.

        Args:
            spec: Compiled ClickHouse source specification.
            params_instance: Concrete params for current run.

        Returns:
            Lazy Polars frame backed by the spooled IPC file.

        Raises:
            InvalidType: When the underlying client does not expose
                ``query_arrow_stream()``.
        """
        client = self._access.open()
        query = self._build_query(spec, params_instance)
        self._log_query_start(spec)
        started = time.perf_counter()
        frame, rows, batches = self._stream_query_to_frame(client, query)
        _log.info(
            ETLEvent.SOURCE_READ_COMPLETED,
            extra={
                ETLKey.TABLE: spec.table_ref.ref,
                ETLKey.ROWS: rows,
                ETLKey.BATCHES: batches,
                LogField.DURATION_MS: elapsed_ms(started),
            },
        )
        return PolarsDeclaredRead(schema=spec.read_schema).apply(frame)

    def command(self, fn: Callable[[Any], None]) -> None:
        """Obtain the ClickHouse client and invoke *fn* with it.

        Implements :class:`~loom.etl.ports.contracts.ClientCommandExecutor`
        so the reader can be passed as ``client_executor`` to avoid opening
        a second connection when the runner already holds one.

        Args:
            fn: Callable that receives the raw ``clickhouse_connect`` client.

        Raises:
            InvalidUse: If neither a connection nor a pre-built client was provided.
            ImportError: If ``clickhouse-connect`` is not installed.
        """
        fn(self._access.open())

    def _build_query(self, spec: ClickHouseSourceSpec, params_instance: Any) -> str:
        columns = (
            ", ".join(self._quote_identifier(col) for col in spec.columns) if spec.columns else "*"
        )
        distinct = "DISTINCT " if spec.distinct else ""
        query = f"SELECT {distinct}{columns} FROM {self._quote_identifier(spec.table_ref.ref)}"

        dialect = ClickHousePredicateDialect(params_instance)
        predicates = tuple(dialect.render(pred) for pred in spec.predicates)
        if predicates:
            query += " WHERE " + " AND ".join(f"({pred})" for pred in predicates)
        return query

    @staticmethod
    def _quote_identifier(name: str) -> str:
        parts = [part for part in name.split(".") if part]
        if not parts:
            raise InvalidValue("ClickHouse identifiers must not be empty.")
        return ".".join(f"`{part.replace('`', '``')}`" for part in parts)

    @staticmethod
    def _query_to_frame(client: Any, query: str) -> tuple[pl.LazyFrame, int]:
        if hasattr(client, "query_arrow"):
            result = pl.from_arrow(client.query_arrow(query))
            if not isinstance(result, pl.DataFrame):
                raise InternalError(
                    "Expected a PyArrow Table from query_arrow(), not a scalar array."
                )
            return result.lazy(), result.height
        if hasattr(client, "query_df"):
            df = pl.from_pandas(client.query_df(query))
            return df.lazy(), df.height
        raise InvalidType(
            "ClickHouse client must expose query_arrow() or query_df() to read sources."
        )

    @staticmethod
    def _stream_query_to_frame(client: Any, query: str) -> tuple[pl.LazyFrame, int, int]:
        if not hasattr(client, "query_arrow_stream"):
            raise InvalidType(
                "ClickHouse client must expose query_arrow_stream() to read in streaming mode."
            )
        if _pa is None:
            raise ImportError(
                "read_streaming requires 'pyarrow'. "
                "Install it with: pip install 'loom-py[clickhouse]'"
            )
        with client.query_arrow_stream(query) as stream:
            iterator = iter(stream)
            try:
                first_chunk = next(iterator)
            except StopIteration:
                frame, rows = ClickHouseSourceReader._query_to_frame(client, query)
                return frame, rows, 0
            tmp = tempfile.NamedTemporaryFile(  # noqa: SIM115
                prefix="loom-clickhouse-", suffix=".arrow", delete=False
            )
            rows = 0
            batches = 0
            try:
                _ipc_opts = _pa.ipc.IpcWriteOptions(compression="lz4")
                with _pa.ipc.new_file(tmp, first_chunk.schema, options=_ipc_opts) as writer:
                    rows += ClickHouseSourceReader._write_arrow_chunk(writer, first_chunk)
                    batches += 1
                    for chunk in iterator:
                        rows += ClickHouseSourceReader._write_arrow_chunk(writer, chunk)
                        batches += 1
            finally:
                tmp.close()
        return pl.scan_ipc(tmp.name, memory_map=False), rows, batches

    @staticmethod
    def _write_arrow_chunk(writer: Any, chunk: Any) -> int:
        assert _pa is not None
        if isinstance(chunk, _pa.Table):
            rows = 0
            for batch in chunk.to_batches():
                writer.write_batch(batch)
                rows += batch.num_rows
            return rows
        writer.write_batch(chunk)
        return int(getattr(chunk, "num_rows", 0))

    @staticmethod
    def _log_query_start(spec: ClickHouseSourceSpec) -> None:
        _log.debug(
            ETLEvent.SOURCE_QUERY_STARTED,
            extra={
                ETLKey.TABLE: spec.table_ref.ref,
                ETLKey.COLUMNS: list(spec.columns) if spec.columns else None,
                ETLKey.PREDICATES: len(spec.predicates),
            },
        )


__all__ = ["ClickHouseSourceReader"]
