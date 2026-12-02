"""``create_schema`` against a real Postgres (T015, FR-014, A11)."""

from __future__ import annotations

import re
import secrets
from dataclasses import replace
from pathlib import Path

import pytest
from sqlalchemy import text

from loom.core.config import ConfigError
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.rls import DatabaseRoles, create_schema, verify
from loom.testing import make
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


@pytest.fixture
async def untriggered(
    scoped_database: BootstrapFactory, tmp_path: Path
) -> tuple[ScopedDatabase, StoreSchema]:
    """A created ``notes`` schema whose guard's ``ddl_command_end`` trigger is disabled."""
    schema = f"evt{secrets.token_hex(3)}"
    database = await scoped_database(schema)
    application = application_for(notes, database, tmp_path, schema=schema)
    await create_schema(database.migrator, application)
    await execute(database.superuser, f"ALTER EVENT TRIGGER loom_guard_{schema}_ddl DISABLE")
    return database, application


class TestCreateSchema:
    async def test_create_schema_protects_every_scoped_table_whatever_the_migrators_path(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database(notes.SCHEMA)
        application = application_for(notes, database, tmp_path)
        await execute(database.superuser, "ALTER ROLE notes_migrator SET search_path = notes")

        await create_schema(database.migrator, application)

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

    async def test_create_schema_refuses_a_login_that_is_not_the_owner(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_login")
        application = application_for(notes, database, tmp_path, schema="notes_login")
        refusal = (
            "the migrator must act as 'notes_login_owner' inside schema 'notes_login', "
            "found 'notes_login_rw' in 'notes_login': run apply_bootstrap"
        )

        with pytest.raises(ConfigError, match=re.escape(refusal)):
            await create_schema(database.write, application)

    async def test_create_schema_refuses_the_owner_landing_in_another_schema(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_away")
        application = application_for(notes, database, tmp_path, schema="notes_away")
        await execute(database.superuser, "ALTER ROLE notes_away_migrator SET search_path = public")

        with pytest.raises(ConfigError, match="found 'notes_away_owner' in 'public'"):
            await create_schema(database.migrator, application)

    async def test_create_schema_refuses_a_hand_built_bootstrap_with_shared_roles(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_shared")
        application = application_for(notes, database, tmp_path, schema="notes_shared")
        roles = make(DatabaseRoles, owner="notes_shared_owner", migrator="notes_shared_owner")
        shared = replace(application, bootstrap=replace(application.bootstrap, roles=roles))

        with pytest.raises(ConfigError, match=r"\.schema: database roles must have distinct"):
            await create_schema(database.migrator, shared)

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

    async def test_verify_reports_a_misconfigured_guard_event_trigger(
        self, untriggered: tuple[ScopedDatabase, StoreSchema]
    ) -> None:
        database, application = untriggered

        report = await verify(database.superuser, application)

        assert ("guard.event_triggers", "missing or misconfigured") in {
            (finding.check, finding.actual.split(": ", 1)[1]) for finding in report.findings
        }

    async def test_create_schema_refuses_a_misconfigured_guard_event_trigger(
        self, untriggered: tuple[ScopedDatabase, StoreSchema]
    ) -> None:
        database, application = untriggered

        with pytest.raises(ConfigError, match=r"missing or misconfigured event triggers \['"):
            await create_schema(database.migrator, application)

    async def test_create_schema_reports_an_unknown_guard_before_its_event_triggers(
        self, untriggered: tuple[ScopedDatabase, StoreSchema]
    ) -> None:
        database, application = untriggered
        guard = application.bootstrap.names.guard
        stray = f"CREATE FUNCTION {guard}.stray() RETURNS int LANGUAGE sql AS 'SELECT 1'"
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
