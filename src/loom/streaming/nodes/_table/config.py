"""Config resolution helpers for the streaming table sink."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from loom.core.config import ConfigContext, ConfigError
from loom.core.connections.clickhouse import ClickHouseConnection
from loom.core.errors import InvalidValue
from loom.core.model.redaction import Dsn
from loom.core.stores.catalog import (
    CLICKHOUSE_BACKEND,
    SQLALCHEMY_BACKEND,
    StoreCatalog,
    StoreSpec,
)
from loom.core.stores.database import DatabaseConfig, decode_database_config
from loom.streaming.nodes._table.common import (
    SQLALCHEMY_INLINE_DATABASE_KEYS,
    ClickHouseSinkConfig,
    DeltaSinkConfig,
    IntoTable,
    SqlAlchemySinkConfig,
)

_ERR_EMPTY_NAME = "IntoTable requires a non-empty name so it can resolve streaming.sinks.<name>."
_RETIRED_STORE_KEY = "database"
"""The sink key that named a ``database.<name>`` section before ``store``."""


@dataclass(frozen=True, slots=True)
class ResolvedSqlAlchemyTableConfig:
    """Resolved SQLAlchemy table sink configuration."""

    sink: SqlAlchemySinkConfig
    database: DatabaseConfig


@dataclass(frozen=True, slots=True)
class ResolvedDeltaTableConfig:
    """Resolved Delta table sink configuration."""

    sink: DeltaSinkConfig


@dataclass(frozen=True, slots=True)
class ResolvedClickHouseTableConfig:
    """Resolved ClickHouse table sink configuration."""

    sink: ClickHouseSinkConfig


@dataclass(frozen=True, slots=True)
class TableSinkConfigs:
    """The sink configuration of each ``IntoTable`` node of a flow, resolved.

    Each node reads its ``streaming.sinks.<name>`` section of *ctx*; a
    SQLAlchemy or ClickHouse sink may name a store of *catalog* instead of
    declaring its connection inline.

    Args:
        ctx: The configuration the sink sections are read from.
        catalog: The stores a sink may name.
    """

    ctx: ConfigContext
    catalog: StoreCatalog

    def sqlalchemy_of(self, node: IntoTable[Any]) -> ResolvedSqlAlchemyTableConfig:
        """Resolve a SQLAlchemy *node*: a ``sqlalchemy`` store of the catalog, or ``url``.

        Raises:
            InvalidValue: When the node has no name.
            ConfigError: When the sink section is missing or names no connection, the
                store is missing or not ``sqlalchemy``, or the connection fails
                validation.
        """
        sink_key, section = self._store_section(
            node, remedy="set 'store' for a stores.<name> section or 'url' inline, not both"
        )
        DatabaseConfig.reject_retired(section, sink_key)
        sink = SqlAlchemySinkConfig.from_config(section, default_table=node.table)
        if sink.store:
            spec = self.catalog.require(
                sink.store, backend=SQLALCHEMY_BACKEND, purpose=f"IntoTable {node.name!r}"
            )
            database = spec.decode(DatabaseConfig)
        elif sink.url:
            database = decode_database_config(
                _inline_database(section), path=sink_key, environment=self.ctx.environment
            )
        else:
            raise ConfigError(
                f"IntoTable '{node.name}': SQLAlchemy sink requires either a 'store' "
                "reference or an inline 'url'."
            )
        return ResolvedSqlAlchemyTableConfig(sink=sink, database=database)

    def delta_of(self, node: IntoTable[Any]) -> ResolvedDeltaTableConfig:
        """Resolve a Delta *node* from its sink section.

        Raises:
            InvalidValue: When the node has no name.
            ConfigError: When the sink section is missing.
        """
        _, section = self._section(node)
        return ResolvedDeltaTableConfig(
            sink=DeltaSinkConfig.from_config(section, default_table=node.table)
        )

    def clickhouse_of(self, node: IntoTable[Any]) -> ResolvedClickHouseTableConfig:
        """Resolve a ClickHouse *node*: the ``clickhouse`` store of the catalog it names.

        Raises:
            InvalidValue: When the node has no name.
            ConfigError: When the sink section is missing or names no store, the
                store is missing or not ``clickhouse``, the store's connection is
                not a ClickHouse one, or the connection fails validation.
        """
        _, section = self._store_section(
            node, remedy="the url comes from stores.<name>, so set 'store' only"
        )
        store = str(section.pop("store", None) or "").strip()
        if not store:
            raise ConfigError(
                f"IntoTable '{node.name}': ClickHouse sink requires a 'store' reference."
            )
        spec = self.catalog.require(
            store, backend=CLICKHOUSE_BACKEND, purpose=f"ClickHouse sink {node.name!r}"
        )
        sink = ClickHouseSinkConfig.from_config(
            section, default_table=node.table, connection=ClickHouseSinkStore(spec).connection()
        )
        return ResolvedClickHouseTableConfig(sink=sink)

    def _section(self, node: IntoTable[Any]) -> tuple[str, dict[str, Any]]:
        """Return the path of *node*'s ``streaming.sinks.<name>`` section and a copy of it.

        The node's ``table``, when set, replaces the section's.

        Raises:
            InvalidValue: When the node has no name.
            ConfigError: When the section is missing.
        """
        if not node.name:
            raise InvalidValue(_ERR_EMPTY_NAME)
        sink_key = f"streaming.sinks.{node.name}"
        if not self.ctx.has(sink_key):
            raise ConfigError(f"IntoTable '{node.name}': no config section found at {sink_key}")
        section = dict(self.ctx.section_or_default(sink_key, dict, {}))
        if node.table:
            section["table"] = node.table
        return sink_key, section

    def _store_section(self, node: IntoTable[Any], *, remedy: str) -> tuple[str, dict[str, Any]]:
        """Return :meth:`_section` for a sink that may name a store of the catalog.

        Raises:
            InvalidValue: As :meth:`_section`, when the node has no name.
            ConfigError: As :meth:`_section`, when the section is missing,
                uses the retired ``database`` key, or sets both ``url`` and
                ``store``, naming *remedy*.
        """
        sink_key, section = self._section(node)
        if _RETIRED_STORE_KEY in section:
            raise ConfigError(
                f"IntoTable '{node.name}': sink config key {_RETIRED_STORE_KEY!r} was renamed to "
                "'store'; "
                "name a stores.<name> section (ADR 0008)."
            )
        if "url" in section and "store" in section:
            raise ConfigError(
                f"IntoTable '{node.name}': the sink section sets both 'url' and 'store'; {remedy}."
            )
        return sink_key, section


_CLICKHOUSE_SCHEMES = frozenset({"clickhouse", "clickhouses", "http", "https"})


@dataclass(frozen=True, slots=True)
class ClickHouseSinkStore:
    """The ``clickhouse`` store a ClickHouse sink names.

    Args:
        spec: The store's spec in the catalog.
    """

    spec: StoreSpec

    def connection(self) -> ClickHouseConnection:
        """Decode the store as the ClickHouse connection every context shares.

        Raises:
            ConfigError: When the section uses the retired ``http_url`` key, holds
                a database of another engine, or is not a valid ClickHouse
                connection.
        """
        raw = self.spec.section()
        if "http_url" in raw:
            raise ConfigError(f"{self.spec.path}.http_url was renamed to url; rename the key")
        address = Dsn.from_section(raw.get("url"))
        url = "" if address is None else address.reveal()
        scheme = url.split("://", 1)[0].lower() if "://" in url else ""
        if scheme and scheme.split("+", 1)[0] not in _CLICKHOUSE_SCHEMES:
            raise ConfigError(
                f"{self.spec.path} holds a database of another engine, but a ClickHouse sink "
                "needs a ClickHouse connection (a clickhouse:// or http(s):// url)"
            )
        return self.spec.decode(ClickHouseConnection)


def _inline_database(sink_cfg: Mapping[str, Any]) -> dict[str, Any]:
    """The relational store keys of a sink that declares its connection inline."""
    return {key: sink_cfg[key] for key in SQLALCHEMY_INLINE_DATABASE_KEYS if key in sink_cfg}


__all__ = [
    "ClickHouseSinkStore",
    "ResolvedClickHouseTableConfig",
    "ResolvedDeltaTableConfig",
    "ResolvedSqlAlchemyTableConfig",
    "TableSinkConfigs",
]
