"""``create_schema`` against a real Postgres (T015, FR-014, A11)."""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import text

from loom.core.config import ConfigError
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.sqlalchemy.rls import create_schema
from tests.helpers.persistence import build_backend
from tests.integration.agnosticism import notes
from tests.integration.rls.conftest import BootstrapFactory, application_for, execute, scalar

pytestmark = pytest.mark.integration


class TestCreateSchema:
    async def test_create_schema_creates_and_protects_every_scoped_table(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database(notes.SCHEMA)
        application = application_for(notes, database, tmp_path)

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

    async def test_create_schema_without_the_bootstrap_names_the_entry_point(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_boot")
        application = application_for(notes, database, tmp_path, schema="missing_guard")

        with pytest.raises(ConfigError, match="apply_bootstrap") as raised:
            await create_schema(database.migrator, application)

        assert "loom schema bootstrap" not in str(raised.value)

    async def test_create_schema_refuses_a_login_that_does_not_act_as_the_owner(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_login")
        application = application_for(notes, database, tmp_path, schema="notes_login")

        with pytest.raises(
            ConfigError, match="must act as 'notes_login_owner' inside schema 'notes_login'"
        ):
            await create_schema(database.write, application)

    async def test_create_schema_calls_the_guard_first_when_the_migrators_path_omits_it(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        database = await scoped_database("notes_path")
        application = application_for(notes, database, tmp_path, schema="notes_path")
        await execute(
            database.superuser, "ALTER ROLE notes_path_migrator SET search_path = notes_path"
        )

        await create_schema(database.migrator, application)

        registered = "SELECT count(*) FROM loom_guard_notes_path.scoped_table"
        assert await scalar(database.superuser, registered) == 3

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

    async def test_a_disabled_guard_event_trigger_stops_create_schema_and_fails_verify(
        self, scoped_database: BootstrapFactory, tmp_path: Path
    ) -> None:
        from loom.stores.sqlalchemy.rls import verify

        database = await scoped_database("notes_evt")
        application = application_for(notes, database, tmp_path, schema="notes_evt")
        await create_schema(database.migrator, application)
        await execute(database.superuser, "ALTER EVENT TRIGGER loom_guard_notes_evt_ddl DISABLE")

        report = await verify(database.superuser, application)
        assert "guard.event_triggers" in {finding.check for finding in report.findings}
        with pytest.raises(ConfigError, match="event trigger"):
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
