"""The async engine of a relational store section."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from typing import Any

from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from loom.core.model.redaction import reveal_for_driver
from loom.core.stores.database import DatabaseConfig


def create_store_engine(config: DatabaseConfig, **engine_kwargs: Any) -> AsyncEngine:
    """Create the async engine of a relational store section.

    ``username`` and ``password``, when set, win over the URL's credentials.
    The driver's ``connect()`` takes
    :meth:`~loom.core.stores.database.DatabaseConfig.client_options`; the
    engine takes ``echo``, ``hide_parameters`` and ``isolation_level``. The
    section's secrets are revealed only to the driver.

    Args:
        config: The store section, or
            :meth:`~loom.core.stores.database.DatabaseConfig.with_url` of it for
            another database login.
        **engine_kwargs: Further ``create_async_engine`` keywords, such as
            ``poolclass``.

    Raises:
        TypeError: When *engine_kwargs* names ``connect_args``, ``echo``,
            ``hide_parameters`` or ``isolation_level``, which *config* decides,
            or sets ``isolation_level`` inside ``execution_options``.

    Example::

        database = schema.database_at(url, source="url")
        async with connect_store(database) as connection:
            ...
    """
    options = engine_kwargs.get("execution_options")
    sets_isolation = "isolation_level" in engine_kwargs or (
        isinstance(options, Mapping) and "isolation_level" in options
    )
    if sets_isolation:
        raise TypeError(
            "isolation_level is the store section's: set stores.<name>.isolation_level, "
            "not an engine keyword or execution option"
        )
    url = make_url(config.url.reveal())
    if config.username is not None:
        url = url.set(username=config.username)
    if config.password is not None:
        url = url.set(password=config.password.reveal())
    return create_async_engine(
        url,
        echo=config.echo,
        hide_parameters=config.hide_parameters,
        isolation_level=config.isolation_level,
        connect_args=reveal_for_driver(config.client_options()),
        **engine_kwargs,
    )


@asynccontextmanager
async def connect_store(config: DatabaseConfig) -> AsyncGenerator[AsyncConnection]:
    """Open one connection to a store section through an engine of its own, disposed on exit.

    The engine is :func:`create_store_engine` of *config* with a ``NullPool``: the
    connection closes with the engine, as a one-off connection must.
    """
    engine = create_store_engine(config, poolclass=NullPool)
    try:
        async with engine.connect() as connection:
            yield connection
    finally:
        await engine.dispose()
