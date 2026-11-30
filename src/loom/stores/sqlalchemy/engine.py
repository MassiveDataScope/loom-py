"""The async engine of a relational store section."""

from __future__ import annotations

from typing import Any

from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from loom.core.model.redaction import reveal_for_driver
from loom.core.stores.database import DatabaseConfig


def create_store_engine(config: DatabaseConfig, **engine_kwargs: Any) -> AsyncEngine:
    """Create the async engine of a relational store section.

    ``username`` and ``password``, when set, win over the URL's credentials.
    The driver's ``connect()`` takes
    :meth:`~loom.core.stores.database.DatabaseConfig.client_options`; the
    engine takes ``echo`` and ``hide_parameters``. The section's secrets are
    revealed only to the driver.

    Args:
        config: The store section, or
            :meth:`~loom.core.stores.database.DatabaseConfig.with_url` of it for
            another database login.
        **engine_kwargs: Further ``create_async_engine`` keywords, such as
            ``poolclass``.

    Raises:
        TypeError: When *engine_kwargs* names ``connect_args``, ``echo`` or
            ``hide_parameters``, which *config* decides.

    Example::

        engine = create_store_engine(schema.database.with_url(url), poolclass=NullPool)
    """
    url = make_url(config.url.reveal())
    if config.username is not None:
        url = url.set(username=config.username)
    if config.password is not None:
        url = url.set(password=config.password.reveal())
    return create_async_engine(
        url,
        echo=config.echo,
        hide_parameters=config.hide_parameters,
        connect_args=reveal_for_driver(config.client_options()),
        **engine_kwargs,
    )
