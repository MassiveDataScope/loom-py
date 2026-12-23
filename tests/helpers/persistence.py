"""Build a store backend the way the composition root does."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from importlib.metadata import EntryPoint
from typing import TYPE_CHECKING, Any, Protocol

import pytest

from loom.connections.aws import AwsClients
from loom.core.config import ConfigContext
from loom.core.model import BaseModel
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores import (
    SERVER_PROFILE,
    PoolMetricsSink,
    RuntimeProfile,
    StorePlugin,
    StorePluginContext,
    StoreWiring,
)
from loom.core.stores.catalog import DEFAULT_STORE, StoreCatalog, StoreKey
from loom.core.stores.database import DatabaseConfig, PoolConfig, SchemaConfig
from loom.core.stores.repository import CursorCodec
from loom.testing import make
from tests.helpers.installed import environment_entry_points

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.plugin import _Store
    from loom.stores.sqlalchemy.session_manager import SessionManager

SessionManagerAt = Callable[..., "SessionManager"]
"""The ``session_manager_at`` fixture: :func:`open_session_manager_at`, closed at teardown."""


class CheckStoreAt(Protocol):
    """The ``check_store`` fixture: a SQLAlchemy store whose manager closes at teardown."""

    def __call__(
        self,
        *,
        schema: SchemaConfig | None = None,
        session_settings: Any = None,
        url: str | None = None,
    ) -> _Store: ...


def catalog_of(ctx: ConfigContext, *entries: EntryPoint) -> StoreCatalog:
    """The stores *ctx* declares, their plugins resolved from exactly *entries*.

    Without entries, from the environment's entry points as at session start.
    """
    installed = InstalledEntryPoints(entries) if entries else environment_entry_points()
    return StoreCatalog.from_config(ctx, installed=installed)


def build_backend(
    backend: StorePlugin,
    ctx: ConfigContext,
    models: Sequence[type[BaseModel]] = (),
    profile: RuntimeProfile = SERVER_PROFILE,
    *,
    pool_metrics: PoolMetricsSink | None = None,
    connection_only: bool = False,
    store: StoreKey = DEFAULT_STORE,
    aws: AwsClients | None = None,
) -> StoreWiring:
    """Build *backend* for *store* with the catalog of *ctx*, loaded once, as a composition does."""
    context = StorePluginContext(
        profile,
        pool_metrics=pool_metrics,
        connection_only=connection_only,
        catalog=catalog_of(ctx),
        store=store,
        cursor_codec=CursorCodec.from_context(ctx),
        aws=AwsClients() if aws is None else aws,
    )
    return backend.build(ctx, models, context)


def record_catalogs(monkeypatch: pytest.MonkeyPatch) -> list[StoreCatalog]:
    """Record every :class:`StoreCatalog` built from now on, in order."""
    built: list[StoreCatalog] = []
    construct = StoreCatalog.__init__

    def recorded(self: StoreCatalog, *args: Any, **kwargs: Any) -> None:
        construct(self, *args, **kwargs)
        built.append(self)

    monkeypatch.setattr(StoreCatalog, "__init__", recorded)
    return built


def open_session_manager_at(
    url: str | None = None,
    *,
    pool: PoolConfig | None = None,
    store: StoreKey = DEFAULT_STORE,
    **options: Any,
) -> SessionManager:
    """A session manager built as the runtime builds one, under the server profile.

    The section is ``make(DatabaseConfig)``, an in-memory SQLite store, at *url*
    when given and with *pool* as its pool keys; *options* are further
    :class:`~loom.stores.sqlalchemy.session_manager.SessionManager` keywords.
    The caller closes it.
    """
    from loom.stores.sqlalchemy.session_manager import SessionManager

    section = make(DatabaseConfig, pool=pool or PoolConfig())
    if url is not None:
        section = section.with_url(url)
    return SessionManager.build(section, SERVER_PROFILE, database=store, **options)
