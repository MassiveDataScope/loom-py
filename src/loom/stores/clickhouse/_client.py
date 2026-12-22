"""Driver boundary for the ClickHouse SQL backend.

Centralizes every touch point with ``clickhouse-connect``: the guarded import
with the install hint, the structural client contract shared by the executor
and the registry, the adapter over the driver ``AsyncClient``, the multi-role
transport workaround and the sanitization of driver error messages (no host,
DSN or stack trace).
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from typing import Any, Protocol, cast
from urllib.parse import quote_plus, urlencode

_INSTALL_HINT = (
    "The ClickHouse SQL backend requires 'clickhouse-connect'. "
    "Install it with: pip install 'loom-kernel[clickhouse]'"
)

try:
    from clickhouse_connect.driver import httpclient  # type: ignore[import-untyped]
    from clickhouse_connect.driver.exceptions import (  # type: ignore[import-untyped]
        DatabaseError,
        OperationalError,
    )

    from loom.connections.clickhouse.client import open_async_client
except ImportError as exc:  # pragma: no cover
    raise ImportError(_INSTALL_HINT) from exc

__all__ = [
    "AsyncClickHouseClient",
    "ClickHouseClientFactory",
    "ClickHouseColumnType",
    "ClickHouseQueryResult",
    "DatabaseError",
    "OperationalError",
    "RepeatedQueryParams",
    "create_driver_client",
    "sanitize_backend_error",
]

_CODE_RE = re.compile(r"Code:\s*(\d+)")

_MULTI_ROLE_PROBE: Mapping[str, Any] = {"role": ("loom_probe_a", "loom_probe_b")}
_MULTI_ROLE_PROBE_ENCODED = "role=loom_probe_a&role=loom_probe_b"
_URLENCODE_ATTR = "urlencode"


class RepeatedQueryParams:
    """Owner of the one change loom makes to the ClickHouse driver.

    The driver encodes a sequence-valued setting as its ``repr``, so a tuple of
    roles cannot travel as ``role=a&role=b``.  :meth:`enable` rebinds the
    ``urlencode`` the driver looks up to :meth:`encode`, which repeats the
    parameter for each item and leaves scalar values exactly as before.
    :meth:`supported` checks the result, so a driver release that drops the
    symbol is detected and callers fail closed.
    """

    @staticmethod
    def encode(
        query: Any,
        doseq: bool = True,
        safe: str | bytes = "",
        encoding: str | None = None,
        errors: str | None = None,
        quote_via: Callable[..., str] = quote_plus,
    ) -> str:
        """Encode query parameters, one per item of a sequence value.

        Mirrors :func:`urllib.parse.urlencode`, whose arguments it forwards,
        with ``doseq`` on by default.

        Args:
            query: Parameters to encode.
            doseq: Whether a sequence value becomes repeated parameters.
            safe: Characters left unquoted.
            encoding: Text encoding of non-ASCII values.
            errors: Encoding error handler.
            quote_via: Quoting function applied to each key and value.

        Returns:
            The encoded query string.
        """
        return urlencode(query, doseq, safe, encoding, errors, quote_via)

    @classmethod
    def enable(cls) -> None:
        """Make the driver use :meth:`encode`; does nothing if it lost the symbol.

        The assignment replaces a third-party module function on purpose, and
        ty types a module function as that exact function, so it is ignored for
        ``invalid-assignment`` only; :meth:`encode` keeps the same signature.
        """
        if getattr(httpclient, _URLENCODE_ATTR, None) is None:
            return
        httpclient.urlencode = cls.encode  # ty: ignore[invalid-assignment]

    @staticmethod
    def supported() -> bool:
        """Report whether the driver emits one HTTP parameter per sequence value.

        Returns:
            ``True`` when a sequence-valued setting is serialized as repeated
            parameters, which is what multi-role queries require.
        """
        encoder = getattr(httpclient, _URLENCODE_ATTR, None)
        if encoder is None:
            return False
        encoded: str = encoder(_MULTI_ROLE_PROBE)
        return encoded == _MULTI_ROLE_PROBE_ENCODED


class ClickHouseColumnType(Protocol):
    """Driver column type exposing its native ClickHouse name."""

    @property
    def name(self) -> str:
        """Native type name (e.g. ``"DateTime64(3, 'UTC')"``)."""
        ...


class ClickHouseQueryResult(Protocol):
    """Surface of the driver query result consumed by the executor."""

    @property
    def result_rows(self) -> Sequence[Sequence[Any]]:
        """Materialized result rows."""
        ...

    @property
    def column_names(self) -> Sequence[str]:
        """Column names in result order."""
        ...

    @property
    def column_types(self) -> Sequence[ClickHouseColumnType]:
        """Column types in result order."""
        ...


class AsyncClickHouseClient(Protocol):
    """Async client surface required by the executor and the registry."""

    @property
    def valid_transport_settings(self) -> AbstractSet[str]:
        """Per-query settings the driver accepts as HTTP transport settings."""
        ...

    async def query(
        self,
        query: str,
        *,
        parameters: Mapping[str, Any] | None = None,
        settings: Mapping[str, Any] | None = None,
    ) -> ClickHouseQueryResult:
        """Run *query* with server-side *parameters* and per-query *settings*."""
        ...

    async def close(self) -> None:
        """Release the underlying connection resources."""
        ...


class ClickHouseClientFactory(Protocol):
    """Factory invoked with the exact ``get_async_client`` keyword arguments."""

    async def __call__(self, **kwargs: Any) -> AsyncClickHouseClient:
        """Create a client for one connection from driver keyword arguments."""
        ...


class _DriverAsyncClientAdapter:
    """Adapts the driver ``AsyncClient`` to :class:`AsyncClickHouseClient`.

    The driver exposes ``valid_transport_settings`` only on the wrapped sync
    client; the adapter surfaces it next to the async ``query``/``close``.
    """

    def __init__(self, async_client: Any) -> None:
        self._async_client = async_client

    @property
    def valid_transport_settings(self) -> AbstractSet[str]:
        """Per-query transport settings reported by the wrapped sync client."""
        return frozenset(self._async_client.client.valid_transport_settings)

    async def query(
        self,
        query: str,
        *,
        parameters: Mapping[str, Any] | None = None,
        settings: Mapping[str, Any] | None = None,
    ) -> ClickHouseQueryResult:
        """Delegate to the driver client (untyped boundary, hence the cast)."""
        result = await self._async_client.query(
            query=query, parameters=parameters, settings=settings
        )
        return cast(ClickHouseQueryResult, result)

    async def close(self) -> None:
        """Close the driver client and shut down its thread pool."""
        await self._async_client.close()


async def create_driver_client(**kwargs: Any) -> AsyncClickHouseClient:
    """Create an adapted driver ``AsyncClient`` from ``get_async_client`` kwargs.

    The client is opened by the ClickHouse island,
    :mod:`loom.connections.clickhouse.client`, the one place loom builds
    a ClickHouse client.

    Args:
        **kwargs: Keyword arguments forwarded verbatim to
            ``clickhouse_connect.get_async_client``.

    Returns:
        The created client adapted to :class:`AsyncClickHouseClient`.
    """
    return _DriverAsyncClientAdapter(await open_async_client(kwargs))


def sanitize_backend_error(message: str) -> str:
    """Reduce a driver error to ClickHouse's error code, which names no value.

    The rest of the message can quote the values a query failed to parse or cast.
    """
    code = _CODE_RE.search(message)
    return "ClickHouse error" if code is None else f"ClickHouse error {code.group(1)}"
