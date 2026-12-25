"""ClickHouse target writer and the client executor of the ClickHouse client steps."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any, Literal

import polars as pl

from loom.core.connections import ClickHouseConnection
from loom.core.errors import InternalError
from loom.etl.declarative.target import TargetSpec
from loom.etl.declarative.target._clickhouse import ClickHouseTableSpec
from loom.etl.declarative.target._client import ClientSpec
from loom.etl.engines.polars._clickhouse_connection import ClickHouseAccess
from loom.etl.event import ETLEvent, ETLKey

_log = logging.getLogger(__name__)


class ClickHouseTargetWriter:
    """Writes a Polars DataFrame to ClickHouse via clickhouse-connect.

    Uses the native HTTP/2 columnar insert protocol — no SQLAlchemy required.
    The client opens at the first write that has rows.

    Args:
        url:        ClickHouse DSN, e.g. ``clickhouse://host:8123/default``; a
                    shortcut for ``connection=ClickHouseConnection(url=url)``.
        connection: The ``storage.clickhouse`` connection: DSN, credentials and
                    bounds.  Mutually exclusive with *url*.

    Raises:
        InvalidValue: When both *url* and *connection* are given.
    """

    def __init__(
        self, url: str | None = None, *, connection: ClickHouseConnection | None = None
    ) -> None:
        self._access = ClickHouseAccess(url, connection, owner="ClickHouseTargetWriter")

    def write(
        self,
        frame: Any,
        spec: ClickHouseTableSpec | TargetSpec,
        params: Any,
        /,
        *,
        streaming: bool = False,
        write_ctx: Any = None,
    ) -> None:
        """Write *frame* to the ClickHouse table described by *spec*.

        For ``replace`` mode the table is truncated before the insert so the
        operation is idempotent (same semantics as ``dbt full_refresh``).
        The truncation window is typically 3–15 s; plan accordingly.

        Args:
            frame:     Polars ``LazyFrame`` or ``DataFrame``.
            spec:      Compiled ClickHouse target spec.
            params:    ETL step params (unused — reserved for future predicate
                       parametrization).
            streaming: Ignored — ClickHouse inserts are always materialised
                       before the network call.
            write_ctx: Execution context for audit-column injection (unused
                       in ClickHouse targets).

        Raises:
            InvalidUse: When a frame with rows arrives and no connection was given.
            MissingExtraError: When ``clickhouse-connect`` is not installed.
        """
        if isinstance(spec, ClientSpec):
            raise InternalError(
                "ClickHouseTargetWriter.write() does not handle ClientSpec. "
                "ClientStep execution is routed by ETLExecutor before write() is called. "
                "This is an internal error — ClientSpec should never reach write()."
            )
        if not isinstance(spec, ClickHouseTableSpec):
            raise InternalError(
                f"ClickHouseTargetWriter.write() does not handle {type(spec).__qualname__}. "
                "The store connectors send a spec to this writer by its 'clickhouse' "
                "kind, so this is an internal error."
            )
        _ = write_ctx
        engine: Literal["streaming", "auto"] = "streaming" if streaming else "auto"
        df: pl.DataFrame = (
            frame.collect(engine=engine) if isinstance(frame, pl.LazyFrame) else frame
        )
        if df.is_empty():
            _log.warning(ETLEvent.WRITE_PRODUCED_NO_ROWS, extra={ETLKey.TABLE: spec.table})
            return

        qualified = f"{spec.database}.{spec.table}" if spec.database else spec.table
        client = self._access.open()

        if spec.write_mode == "replace":
            client.command(f"TRUNCATE TABLE IF EXISTS {qualified}")
            _log.debug(ETLEvent.CLICKHOUSE_TABLE_TRUNCATED, extra={ETLKey.TABLE: qualified})

        column_names = df.columns
        data = [df[col].to_list() for col in column_names]
        _log.debug(
            ETLEvent.CLICKHOUSE_INSERT_STARTED,
            extra={
                ETLKey.ROWS: len(df),
                ETLKey.TABLE: qualified,
            },
        )
        client.insert(
            qualified,
            data,
            column_names=column_names,
            column_oriented=True,
        )


class ClickHouseClientExecutor:
    """Provides a ClickHouse client to :class:`~loom.etl.pipeline.ClientStep` instances.

    Implements :class:`~loom.etl.ports.ClientCommandExecutor`.
    The Polars engine builds it when ``storage.clickhouse`` is configured.

    Args:
        url:        ClickHouse DSN, e.g. ``clickhouse://host:8123/db``; a shortcut
                    for ``connection=ClickHouseConnection(url=url)``.
        connection: The ``storage.clickhouse`` connection: DSN, credentials and
                    bounds.  Mutually exclusive with *url*.
        client:     Pre-built ``clickhouse_connect`` client.  Use for testing or
                    when the client is managed externally.  Takes precedence
                    over *url* and *connection*.

    Raises:
        ImportError: If ``clickhouse-connect`` is not installed and *client*
            is not provided.
        InvalidValue: When both *url* and *connection* are given.
        InvalidUse: When none
            of the three is provided and :meth:`command` is called.
    """

    def __init__(
        self,
        url: str | None = None,
        *,
        connection: ClickHouseConnection | None = None,
        client: Any | None = None,
    ) -> None:
        self._access = ClickHouseAccess(url, connection, client, owner="ClickHouseClientExecutor")

    def command(self, fn: Callable[[Any], None]) -> None:
        """Resolve the ClickHouse client and invoke *fn* with it.

        Args:
            fn: Callable produced by the executor that accepts the raw
                ``clickhouse_connect`` client and executes the step logic.

        Raises:
            InvalidUse: If neither a connection nor a pre-built client was provided.
            ImportError: If ``clickhouse-connect`` is not installed.
        """
        fn(self._access.open())


__all__ = ["ClickHouseClientExecutor", "ClickHouseTargetWriter"]
