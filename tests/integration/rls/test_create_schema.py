"""``create_schema`` against a real Postgres (T015, FR-014, A11)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from loom.core.config import ConfigError
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.rls import create_schema, verify
from loom.stores.sqlalchemy.rls.integrity import startup_problems
from tests.helpers.persistence import build_backend
from tests.integration.agnosticism import notes
from tests.integration.rls.conftest import (
    BootstrapFactory,
    ScopedDatabase,
    application_for,
    execute,
    scalar,
)

pytestmark = pytest.mark.integration

_TRIGGERS = "guard.event_triggers"
_TRIGGER_DETAILS = (
    "loom_guard_{schema}_ddl: missing or misconfigured; "
    "loom_guard_{schema}_drop: missing or misconfigured"
)
Surface = Callable[[ScopedDatabase, StoreSchema], Awaitable[str]]


async def _create_schema_refusal(database: ScopedDatabase, application: StoreSchema) -> str:
    with pytest.raises(ConfigError) as refused:
        await create_schema(database.migrator, application)
    return str(refused.value)


async def _verify_findings(database: ScopedDatabase, application: StoreSchema) -> str:
    report = await verify(database.superuser, application)
    return "; ".join(f.actual for f in report.findings if f.check == _TRIGGERS)


async def _startup_problems(database: ScopedDatabase, application: StoreSchema) -> str:
    engine = create_async_engine(database.write, poolclass=NullPool)
    try:
        async with engine.connect() as connection:
            guard = f"loom_guard_{database.schema}"
            problems = await startup_problems(connection, guard, application.scoped)
    finally:
        await engine.dispose()
    return "; ".join(f"{p.subject}: {p.actual}" for p in problems if p.check == _TRIGGERS)


class TestCreateSchema:
    async def test_create_schema_protects_every_scoped_table_whatever_the_migrators_path(
        self, scoped_database: BootstrapFactory, tmp_path: Path, loom_statements: list[str]
    ) -> None:
        database = await scoped_database(notes.SCHEMA)
        application = application_for(notes, database, tmp_path)
        await execute(database.superuser, "ALTER ROLE notes_migrator SET search_path = notes")
        loom_statements.clear()

        await create_schema(database.migrator, application)

        assert loom_statements[:5] == [
            "lock_timeout",
            "other",
            "landing",
            "revision",
            "event_triggers",
        ]

        registered = "SELECT count(*) FROM loom_guard_notes.scoped_table"
        assert await scalar(database.superuser, registered) == 3
        asserted = "SELECT 1 FROM (SELECT loom_guard_notes.assert_scoped_schema()) AS guard"
        assert await scalar(database.superuser, asserted) == 1
        assert await scalar(database.read, "SELECT count(*) FROM notes.notes") == 0

    async def test_create_schema_is_idempotent(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_twice")
        application = application_for(notes, database, tmp_path, schema="notes_twice")

        await create_schema(database.migrator, application)
        await create_schema(database.migrator, application)

        registered = "SELECT count(*) FROM loom_guard_notes_twice.scoped_table"
        assert await scalar(database.superuser, registered) == 3

    @pytest.mark.parametrize(
        ("login", "landing", "found"),
        [
            ("write", "notes_land", "'notes_land_rw' in 'notes_land'"),
            ("migrator", "public", "'notes_land_owner' in 'public'"),
        ],
        ids=["not-the-owner", "owner-in-another-schema"],
    )
    async def test_create_schema_refuses_a_migrator_not_landing_as_the_owner_in_the_schema(
        self,
        scoped_database: BootstrapFactory,
        tmp_path: Path,
        login: str,
        landing: str,
        found: str,
    ) -> None:
        database = await scoped_database("notes_land")
        application = application_for(notes, database, tmp_path, schema="notes_land")
        landing_path = f"ALTER ROLE notes_land_migrator SET search_path = {landing}"
        await execute(database.superuser, landing_path)

        with pytest.raises(ConfigError) as refused:
            await create_schema(getattr(database, login), application)

        assert str(refused.value) == (
            "the migrator must act as 'notes_land_owner' inside schema 'notes_land', "
            f"found {found}: run apply_bootstrap"
        )

    async def test_create_schema_refuses_a_hand_built_bootstrap_with_shared_roles(
        self, shared_roles: tuple[ScopedDatabase, StoreSchema]
    ) -> None:
        database, shared = shared_roles

        with pytest.raises(ConfigError) as refused:
            await create_schema(database.migrator, shared)

        assert str(refused.value) == (
            f"{shared.path}.schema: database roles must have distinct names; "
            "repeated: ['notes_shared_owner']"
        )

    async def test_the_standard_backend_wires_scopes_and_refuses_bypass_connections(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        from loom.core.config import ConfigContext
        from loom.core.identity import Identity, reset_identity, set_identity
        from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
        from loom.stores.sqlalchemy.rls.sources import (
            clear_scope_sources,
            register_scope_source,
        )

        database = await scoped_database("notes_wired")
        application = application_for(notes, database, tmp_path, schema="notes_wired")
        await create_schema(database.migrator, application)
        seed = (
            "INSERT INTO notes_wired.notes (owner_id, editor, body) "
            "VALUES ('u1', 'e', 'mine'), ('u2', 'e', 'theirs')"
        )
        await execute(database.bypass, seed)

        def backend(url: str):
            config = {
                "app": {"name": "wired"},
                "stores": {
                    "default": {
                        "backend": "sqlalchemy",
                        "url": url,
                        "schema": {
                            "mode": "external",
                            "scopes": {"owner": "identity.subject", "editor": "request.editor"},
                            "guard": "loom_guard_notes_wired",
                        },
                    },
                    "settings": {"cursors": {"signing": "ephemeral"}},
                },
            }
            return build_backend(
                SQLAlchemyStorePlugin(),
                ConfigContext.from_dict(config),
                notes.MODELS,
                SERVER_PROFILE,
            )

        register_scope_source("editor", lambda: None)
        try:
            wiring = backend(database.write)
            wiring.prepare_models(notes.MODELS)
            await wiring.startup_checks()
            async with wiring.lifespan_init():
                manager = wiring.uow_factory._session_manager  # type: ignore[union-attr]
                token = set_identity(Identity(subject="u1"))
                try:
                    async with manager.session() as session:
                        bodies = (await session.execute(text("SELECT body FROM notes"))).scalars()
                        assert list(bodies) == ["mine"]
                finally:
                    reset_identity(token)
                async with manager.session() as session:
                    anonymous = await session.execute(text("SELECT count(*) FROM notes"))
                    assert anonymous.scalar() == 0

            bypass = backend(database.bypass)
            bypass.prepare_models(notes.MODELS)
            with pytest.raises(ConfigError, match="bypass"):
                await bypass.startup_checks()
        finally:
            clear_scope_sources()

    @pytest.mark.parametrize(
        ("surface", "expected"),
        [
            (
                _create_schema_refusal,
                "the guard of schema '{schema}' has missing or misconfigured event triggers "
                "['loom_guard_{schema}_ddl', 'loom_guard_{schema}_drop']: "
                "run apply_bootstrap again",
            ),
            (_verify_findings, _TRIGGER_DETAILS),
            (_startup_problems, _TRIGGER_DETAILS),
        ],
        ids=["create", "verify", "startup"],
    )
    async def test_misconfigured_event_triggers_read_alike_everywhere(
        self,
        damaged_guard: tuple[ScopedDatabase, StoreSchema],
        surface: Surface,
        expected: str,
    ) -> None:
        database, application = damaged_guard

        text_read = await surface(database, application)

        assert text_read == expected.format(schema=database.schema)

    async def test_create_schema_reports_an_unknown_guard_before_its_event_triggers(
        self, damaged_guard: tuple[ScopedDatabase, StoreSchema]
    ) -> None:
        database, application = damaged_guard
        stray = (
            f"CREATE FUNCTION loom_guard_{database.schema}.stray() RETURNS int "
            "LANGUAGE sql AS 'SELECT 1'"
        )
        await execute(database.superuser, stray)

        with pytest.raises(ConfigError, match="is not one this release of loom ships"):
            await create_schema(database.migrator, application)

    async def test_external_mode_refuses_a_bypass_connection_without_scoped_tables(
        self,
        scoped_database: BootstrapFactory,
    ) -> None:
        from loom.core.config import ConfigContext
        from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
        from tests.unit.core.locator_fixtures.plain import Widget

        database = await scoped_database("plain_external")
        await execute(
            database.migrator,
            "SET ROLE plain_external_owner",
            "CREATE TABLE plain_external.widgets (id integer PRIMARY KEY, name text)",
        )
        config = {
            "app": {"name": "plain"},
            "stores": {
                "default": {
                    "backend": "sqlalchemy",
                    "url": database.bypass,
                    "schema": {"mode": "external"},
                },
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
        }
        wiring = build_backend(
            SQLAlchemyStorePlugin(), ConfigContext.from_dict(config), (Widget,), SERVER_PROFILE
        )
        wiring.prepare_models((Widget,))

        with pytest.raises(ConfigError, match="bypass"):
            await wiring.startup_checks()
