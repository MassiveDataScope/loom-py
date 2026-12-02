"""Registered factories for the store value objects whose every field has a meaningful default.

Importing ``make`` or ``SampleFactory`` from :mod:`loom.testing` registers them, so
``make(QuerySpec, limit=2)`` keeps the offset mode, the first page and no filter
instead of a generated one, and any type nesting these values builds with no
declaration.
"""

from __future__ import annotations

from polyfactory import Use

from loom.core.model.redaction import Dsn
from loom.core.stores.database import DatabaseConfig
from loom.core.stores.repository.query import FilterParams, PageParams, QuerySpec
from loom.core.stores.sql.abc import SqlExecutionOptions
from loom.core.stores.sql.config import SqlConnectionConfig, SqlEndpointConfig
from loom.testing.data import SampleFactory


class PageParamsFactory(SampleFactory[PageParams]):
    """The first page of the default size."""

    __set_as_default_factory_for_type__ = True
    __use_defaults__ = True


class FilterParamsFactory(SampleFactory[FilterParams]):
    """No equality filter."""

    __set_as_default_factory_for_type__ = True
    __use_defaults__ = True


class QuerySpecFactory(SampleFactory[QuerySpec]):
    """An unfiltered, unsorted query for the first offset page."""

    __set_as_default_factory_for_type__ = True
    __use_defaults__ = True


class DatabaseConfigFactory(SampleFactory[DatabaseConfig]):
    """An in-memory SQLite section with every other key at its default."""

    __set_as_default_factory_for_type__ = True
    __use_defaults__ = True
    url = Use(lambda: Dsn("sqlite+aiosqlite:///:memory:"))


class SqlEndpointConfigFactory(SampleFactory[SqlEndpointConfig]):
    """No REST endpoint: disabled, with no auth mode."""

    __set_as_default_factory_for_type__ = True
    __use_defaults__ = True


class SqlConnectionConfigFactory(SampleFactory[SqlConnectionConfig]):
    """A ClickHouse connection with no role, no endpoint and every limit at its default."""

    __set_as_default_factory_for_type__ = True
    __use_defaults__ = True
    url = Use(lambda: Dsn("http://clickhouse.test:8123"))


class SqlExecutionOptionsFactory(SampleFactory[SqlExecutionOptions]):
    """A read-only first page of a thousand rows, with no role."""

    __set_as_default_factory_for_type__ = True
    __use_defaults__ = True
    limit = Use(lambda: 1000)
