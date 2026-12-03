"""``create_schema`` against a real Postgres (T015, FR-014, A11)."""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import event, text

from loom.core.config import ConfigContext, ConfigError
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from loom.stores.sqlalchemy.rls import verify
from tests.helpers.persistence import build_backend
from tests.integration.agnosticism import notes
from tests.integration.rls.conftest import (
    SHARED_ROLES,
    BootstrapFactory,
    HandBuilt,
    ScopedDatabase,
    StreamedResults,
    application_for,
    execute,
    scalar,
    store_section,
)

pytestmark = pytest.mark.integration


class TestCreateSchema:
    async def test_create_schema_protects_every_scoped_table_whatever_the_migrators_path(
        self, scoped_database: BootstrapFactory, tmp_path: Path, loom_statements: list[str]
    ) -> None:
        database = await scoped_database(notes.SCHEMA)
        application = application_for(notes, database, tmp_path)
        await execute(database.superuser, "ALTER ROLE notes_migrator SET search_path = notes")
        loom_statements.clear()
        event.listen(
            application.metadata,
            "before_create",
            lambda *_, **__: loom_statements.append("create_all"),
        )

        await application.create_tables(database.migrator)

        before_create_all = loom_statements[: loom_statements.index("create_all")]
        assert [label for label in before_create_all if label != "table_check"] == [
            *("lock_timeout", "other", "landing", "revision", "event_triggers")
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

        await application.create_tables(database.migrator)
        await application.create_tables(database.migrator)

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
            await application.create_tables(getattr(database, login))

        assert str(refused.value) == (
            "the migrator must act as 'notes_land_owner' inside schema 'notes_land', "
            f"found {found}: run apply_bootstrap"
        )

    async def test_create_schema_refuses_a_streamed_migrator_that_is_not_the_owner(
        self,
        scoped_database: BootstrapFactory,
        tmp_path: Path,
        streamed_results: StreamedResults,
    ) -> None:
        database = await scoped_database("notes_streamed")
        application = application_for(notes, database, tmp_path, schema="notes_streamed")

        with (
            streamed_results(),
            pytest.raises(ConfigError, match="found 'notes_streamed_rw' in 'notes_streamed'"),
        ):
            await application.create_tables(database.write)

    async def test_create_schema_refuses_a_hand_built_bootstrap_with_shared_roles(
        self, hand_built: HandBuilt
    ) -> None:
        database, shared = hand_built(roles=SHARED_ROLES)

        with pytest.raises(ConfigError) as refused:
            await shared.create_tables(database.migrator)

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
        from loom.stores.sqlalchemy.rls.sources import clear_scope_sources, register_scope_source

        database = await scoped_database("notes_wired")
        application = application_for(notes, database, tmp_path, schema="notes_wired")
        await application.create_tables(database.migrator)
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

    async def test_create_schema_names_misconfigured_event_triggers_in_full(
        self, damaged_guard: tuple[ScopedDatabase, StoreSchema]
    ) -> None:
        database, application = damaged_guard
        guard = f"loom_guard_{database.schema}"

        with pytest.raises(ConfigError) as refused:
            await application.create_tables(database.migrator)

        assert str(refused.value) == (
            f"the guard of schema '{database.schema}' has missing or misconfigured event "
            f"triggers ['{guard}_ddl', '{guard}_drop']: run apply_bootstrap again"
        )

    async def test_verify_names_misconfigured_event_triggers_in_full(
        self, damaged_guard: tuple[ScopedDatabase, StoreSchema]
    ) -> None:
        database, application = damaged_guard
        guard = f"loom_guard_{database.schema}"

        report = await verify(database.superuser, application)

        assert [f.actual for f in report.findings if f.check == "guard.event_triggers"] == [
            f"{guard}_ddl: missing or misconfigured",
            f"{guard}_drop: missing or misconfigured",
        ]

    async def test_startup_names_misconfigured_event_triggers_in_full(
        self, damaged_guard: tuple[ScopedDatabase, StoreSchema], notes_wiring: None
    ) -> None:
        database, _ = damaged_guard
        guard = f"loom_guard_{database.schema}"
        stores = {"default": store_section(database, notes.SCOPE_BINDINGS)}
        settings = {"settings": {"cursors": {"signing": "ephemeral"}}}
        config = ConfigContext.from_dict({"app": {"name": "damaged"}, "stores": stores | settings})
        wiring = build_backend(SQLAlchemyStorePlugin(), config, notes.MODELS, SERVER_PROFILE)
        wiring.prepare_models(notes.MODELS)

        with pytest.raises(ConfigError) as refused:
            await wiring.startup_checks()

        assert str(refused.value) == (
            f"the guard {guard} or the scoped tables differ from what this release of loom "
            f"ships: guard.event_triggers {guard}_ddl: missing or misconfigured; "
            f"guard.event_triggers {guard}_drop: missing or misconfigured"
        )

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
            await application.create_tables(database.migrator)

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
