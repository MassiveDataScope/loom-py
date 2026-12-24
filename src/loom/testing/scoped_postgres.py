"""A test application on a real Postgres, where row-level security applies."""

from __future__ import annotations

import secrets
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar

from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from loom.composition.application import Application
from loom.core.config import ConfigError
from loom.core.stores.catalog import DEFAULT_STORE, SQLALCHEMY_BACKEND, StoreCatalog
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.rls import GuardBootstrap
from loom.testing.application import TestApp


@dataclass(frozen=True, slots=True)
class ScopedPostgres:
    """Runs a :class:`~loom.testing.TestApp` whose models are ``RowScoped``.

    Each run creates a database with its guard, its roles and the application's
    tables, and connects the application as its ``write`` user, which row-level
    security restrains. The database and the roles are dropped afterwards.

    Example::

        INVOICING = TestApp(Invoice).with_store_config(
            schema={"scopes": {"tenant": "identity.tenant"}}
        )

        async with ScopedPostgres(admin_url).running(INVOICING, tmp_path) as app:
            with IdentityContext.as_transport_caller(acme):
                await app.repositories[Invoice].create({"tenant_id": "acme", "total": 10})

    Args:
        admin_url: The ``postgresql+asyncpg`` URL of a superuser on a server for tests.
    """

    admin_url: str

    _TARGET_ARGS: ClassVar[frozenset[str]] = frozenset(
        {"database", "dsn", "host", "port", "service"}
    )

    @asynccontextmanager
    async def running(self, app: TestApp, directory: Path) -> AsyncGenerator[Application]:
        """Create the database, start *app* on it and yield the application.

        The seed rows of *app* are created with no caller, so they fit global
        tables; create the rows of a scoped table as a caller, in the test.

        Args:
            app: The application, with ``schema.scopes`` in its store config.
                The names of the schema and its roles are set here.
            directory: Where the application keeps its files; pytest's ``tmp_path``.

        Raises:
            ConfigError: When no model of *app* is scoped or audited, or when the
                ``connect_args`` of its store choose another server or database.
        """
        name = f"loom_test_{secrets.token_hex(4)}"
        password = secrets.token_urlsafe(16)
        named = app.with_store_config(
            username=None,
            password=None,
            schema={**app._store_config.get("schema", {}), **self._schema_section(name)},
        )
        superuser = self._url(name)
        project = named._project(superuser, directory)
        store = StoreCatalog.from_config(project.config, installed=project.installed).require(
            DEFAULT_STORE, backend=SQLALCHEMY_BACKEND, purpose="ScopedPostgres"
        )
        database = store.decode(DatabaseConfig)
        self._refuse_other_target(database, store.path)
        schema = StoreSchema._from_models(
            named.recipe(project).discovered.models,
            database,
            path=store.path,
            store=DEFAULT_STORE,
        )
        bootstrap = schema.require_bootstrap("ScopedPostgres runs")
        created_roles: tuple[str, ...] = ()
        await self._execute(f'CREATE DATABASE "{name}"')
        try:
            await GuardBootstrap(bootstrap).apply(
                schema.database, {f"{name}_migrator": password, f"{name}_app": password}
            )
            created_roles = bootstrap.role_names
            await schema.create_tables(self._url(name, f"{name}_migrator", password))
            app_url = self._url(name, f"{name}_app", password)
            async with named._running_at(app_url, directory) as running:
                yield running
        finally:
            await self._execute(
                f'DROP DATABASE "{name}" WITH (FORCE)',
                *(f'DROP ROLE "{role}"' for role in created_roles),
            )

    def _refuse_other_target(self, database: DatabaseConfig, path: str) -> None:
        refused = sorted(self._TARGET_ARGS.intersection(database.client_options()))
        if refused:
            raise ConfigError(
                f"{path}.connect_args: {', '.join(refused)} would connect outside the "
                "database that ScopedPostgres creates; remove it from the test's store config"
            )

    def _schema_section(self, name: str) -> dict[str, Any]:
        return {
            "mode": "external",
            "name": name,
            "guard": f"{name}_guard",
            "roles": {"owner": f"{name}_owner", "migrator": f"{name}_migrator"},
            "groups": {"readers": f"{name}_readers", "writers": f"{name}_writers"},
            "database_users": {f"{name}_app": {"login": True, "access": "write"}},
            "version_tables": {"structure": "alembic_version", "data": "alembic_version_data"},
        }

    def _url(self, database: str, user: str | None = None, password: str | None = None) -> str:
        url = make_url(self.admin_url).set(database=database)
        if user is not None:
            url = url.set(username=user, password=password)
        return url.render_as_string(hide_password=False)

    async def _execute(self, *statements: str) -> None:
        engine = create_async_engine(
            self.admin_url, poolclass=NullPool, isolation_level="AUTOCOMMIT"
        )
        try:
            async with engine.connect() as connection:
                for statement in statements:
                    await connection.execute(text(statement))
        finally:
            await engine.dispose()
