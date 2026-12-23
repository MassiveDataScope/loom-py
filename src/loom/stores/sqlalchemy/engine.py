"""The async engine of a relational store section."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, cast

from sqlalchemy.engine import URL, make_url
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool, Pool

from loom.core.model.redaction import reveal_for_driver
from loom.core.stores.database import DatabaseConfig


@dataclass(frozen=True, slots=True)
class StoreEngine:
    """Create SQLAlchemy engines and one-off connections for a store.

    Attributes:
        database: The store section, optionally with a different login set via
            :meth:`~loom.core.stores.database.DatabaseConfig.with_url`.
    """

    database: DatabaseConfig

    def create(self, **engine_kwargs: Any) -> AsyncEngine:
        """Return SQLAlchemy's :class:`~sqlalchemy.ext.asyncio.AsyncEngine`.

        The store's explicit username and password override URL credentials.
        The driver receives the store's client options. The engine receives
        its echo, parameter visibility and isolation level settings.

        Args:
            **engine_kwargs: Further ``create_async_engine`` keywords, such as
                ``poolclass``.

        Raises:
            TypeError: If a keyword supplies ``connect_args``, ``echo``,
                ``hide_parameters`` or ``isolation_level``, or if
                ``execution_options`` contains ``isolation_level``.
        """
        config = self.database
        options = engine_kwargs.get("execution_options")
        sets_isolation = "isolation_level" in engine_kwargs or (
            isinstance(options, Mapping) and "isolation_level" in options
        )
        if sets_isolation:
            raise TypeError(
                "isolation_level is the store section's: set stores.<name>.isolation_level, "
                "not an engine keyword or execution option"
            )
        return create_async_engine(
            self._url(),
            echo=config.echo,
            hide_parameters=config.hide_parameters,
            isolation_level=config.isolation_level,
            connect_args=reveal_for_driver(config.client_options()),
            **engine_kwargs,
        )

    def default_pool_class(self) -> type[Pool]:
        """The pool class SQLAlchemy's dialect picks for the store's address.

        An in-memory SQLite database takes a ``StaticPool``, a server database
        a ``QueuePool``.
        """
        url = self._url()
        dialect = cast("type[DefaultDialect]", url.get_dialect())
        return dialect.get_pool_class(url)

    def _url(self) -> URL:
        """The address the driver dials: the store's explicit username and password win."""
        config = self.database
        url = make_url(config.url.reveal())
        if config.username is not None:
            url = url.set(username=config.username)
        if config.password is not None:
            url = url.set(password=config.password.reveal())
        return url

    @asynccontextmanager
    async def connect(self) -> AsyncGenerator[AsyncConnection]:
        """Open one connection through a dedicated ``NullPool`` engine.

        The engine is disposed when the context exits, including on failure.

        Yields:
            The SQLAlchemy async connection.

        Example::

            database = schema.database_at(url, source="url")
            async with StoreEngine(database).connect() as connection:
                ...
        """
        engine = self.create(poolclass=NullPool)
        try:
            async with engine.connect() as connection:
                yield connection
        finally:
            await engine.dispose()
