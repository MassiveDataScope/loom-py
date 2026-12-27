from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import Awaitable, Callable
from datetime import time
from typing import cast

import msgspec
import pytest
from sqlalchemy import MetaData, event, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from loom.composition import Application
from loom.core.authz.elevation import ElevationSink
from loom.core.bootstrap.kernel import Kernel
from loom.core.config import ConfigError
from loom.core.config.convert import convert_config
from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, ColumnType, RowScoped, ScopedField
from loom.core.model.scoped import ScopedTables
from loom.core.model.types import Integer, Text
from loom.core.resources import Resource
from loom.core.stores.database import DatabaseConfig, SchemaConfig, SchemaRoles
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.plugin import check_time_zone_columns
from loom.stores.sqlalchemy.rls import SQLAlchemyStoreElevation
from loom.stores.sqlalchemy.schema import compile_all, scoped_tables
from loom.testing import make
from tests.helpers.composition import SQLITE_STORE
from tests.helpers.elevation import sink_for
from tests.helpers.persistence import (
    CheckStoreAt,
    SessionManagerAt,
    open_session_manager_at,
)
from tests.unit.core.repository.sqlalchemy.conftest import ObservedApplicationAt, SQLAlchemyWiringAt


class Plain(BaseModel):
    __tablename__ = "plain_items"
    id: int = ColumnField(Integer, primary_key=True)
    name: str = ColumnField(Text)


class Scoped(BaseModel, RowScoped):
    __tablename__ = "scoped_items"
    holder: int = ScopedField(Integer, primary_key=True, scope="holder")
    id: int = ColumnField(Integer, primary_key=True)


class Zoned(BaseModel):
    __tablename__ = "zoned_items"
    id: int = ColumnField(Integer, primary_key=True)
    closes_at: time = ColumnField(ColumnType("Time", kwargs=(("timezone", True),)))


class TestSchemaMode:
    def _zoned(self) -> MetaData:
        metadata = MetaData()
        compile_all(Zoned, metadata=metadata)
        return metadata

    def _scoped(self) -> ScopedTables:
        metadata = MetaData()
        compile_all(Scoped, metadata=metadata)
        return scoped_tables(metadata)

    def test_schema_config_defaults_and_is_frozen(self) -> None:
        config = convert_config(
            {"url": "sqlite+aiosqlite://"}, DatabaseConfig, strict=True, environment=None
        )

        assert config.schema.mode == "create_all"
        assert config.schema.allow_unprotected_dialect is False
        with pytest.raises(AttributeError):
            config.schema.mode = "external"  # type: ignore[misc]

    def test_schema_config_reads_mode_and_the_dialect_opt_out(self) -> None:
        raw = {
            "url": "sqlite+aiosqlite://",
            "schema": {"mode": "external", "allow_unprotected_dialect": True},
        }

        config = convert_config(raw, DatabaseConfig, strict=True, environment=None)

        assert config.schema == SchemaConfig(mode="external", allow_unprotected_dialect=True)

    def test_an_unknown_mode_is_rejected(self) -> None:
        with pytest.raises(msgspec.ValidationError):
            convert_config(
                {"url": "x", "schema": {"mode": "drop"}},
                DatabaseConfig,
                strict=True,
                environment=None,
            )

    def test_has_session_settings_is_false_without_a_provider_and_true_with_one(self) -> None:
        url = "postgresql+asyncpg://u:p@localhost/db"
        plain = open_session_manager_at(url)
        scoped = open_session_manager_at(url, session_settings=lambda: None)

        assert plain.has_session_settings is False
        assert scoped.has_session_settings is True

    async def test_a_missing_guard_is_refused_before_any_statement(
        self, check_store: CheckStoreAt
    ) -> None:
        no_statement = cast(AsyncConnection, object())
        store = check_store()
        tables = ScopedTables()

        with pytest.raises(ConfigError) as caught:
            await store.startup_problems(no_statement, tables)

        assert str(caught.value).startswith("stores.default.schema.guard is required")

    def test_startup_without_scoped_models_changes_nothing(self, check_store: CheckStoreAt) -> None:
        assert check_store().startup_checks("sqlite", ScopedTables()) == ()

    def test_startup_refuses_create_all_with_scoped_models_on_postgres(
        self, check_store: CheckStoreAt
    ) -> None:
        store = check_store()
        scoped = self._scoped()

        with pytest.raises(ConfigError, match=r"create_tables\(migrator_url"):
            store.startup_checks("postgresql", scoped)

    def test_startup_refuses_scoped_models_on_another_dialect_unless_allowed(
        self, check_store: CheckStoreAt
    ) -> None:
        scoped_models = self._scoped()
        allowed = SchemaConfig(allow_unprotected_dialect=True)

        store = check_store()

        with pytest.raises(ConfigError, match=r"sqlite.*scoped_items"):
            store.startup_checks("sqlite", scoped_models)

        assert check_store(schema=allowed).startup_checks("sqlite", scoped_models) == (
            "scoped_items",
        )

    def test_startup_refuses_create_all_for_an_owner_store_on_postgres(
        self, check_store: CheckStoreAt
    ) -> None:
        store = check_store(schema=SchemaConfig(roles=make(SchemaRoles)))
        tables = ScopedTables()

        with pytest.raises(
            ConfigError, match=r"create_tables\(.*stores\.default\.schema\.mode: external"
        ):
            store.startup_checks("postgresql", tables)

    @pytest.mark.parametrize(
        ("guard", "dialect"),
        [("loom_guard", "postgresql"), (None, "sqlite")],
        ids=["guarded", "not-postgres"],
    )
    def test_startup_keeps_create_all_for_another_store_with_roles(
        self, check_store: CheckStoreAt, guard: str | None, dialect: str
    ) -> None:
        store = check_store(schema=SchemaConfig(roles=make(SchemaRoles), guard=guard))

        assert store.startup_checks(dialect, ScopedTables()) == ()

    def test_startup_never_creates_the_schema_with_the_application_session(
        self, check_store: CheckStoreAt
    ) -> None:
        external = SchemaConfig(mode="external")

        store = check_store(session_settings=lambda: {})
        tables = ScopedTables()

        with pytest.raises(ConfigError, match="session settings"):
            store.startup_checks("sqlite", tables)

        assert (
            check_store(schema=external, session_settings=lambda: {}).startup_checks(
                "sqlite", ScopedTables()
            )
            == ()
        )

    async def test_create_all_mode_with_the_dialect_opt_out_warns_and_creates_plain_tables(
        self,
        caplog: pytest.LogCaptureFixture,
        sqlalchemy_wiring_at: SQLAlchemyWiringAt,
    ) -> None:
        wiring = sqlalchemy_wiring_at("sqlite+aiosqlite://", Scoped, allow_unprotected_dialect=True)
        wiring.prepare_models((Scoped,))

        with caplog.at_level(logging.WARNING):
            await wiring.startup_checks()

        async with wiring.lifespan_init():
            pass

        assert [
            record.__dict__[SqlalchemyKey.TABLES]
            for record in caplog.records
            if record.msg == SqlalchemyEvent.SCOPED_TABLES_UNPROTECTED
        ] == [["scoped_items"]]

    def test_external_mode_refuses_scoped_models_on_another_dialect_unless_allowed(
        self, check_store: CheckStoreAt
    ) -> None:
        external = SchemaConfig(mode="external")
        scoped_models = self._scoped()
        allowed = SchemaConfig(mode="external", allow_unprotected_dialect=True)

        store = check_store(schema=external, session_settings=lambda: {})

        with pytest.raises(ConfigError, match="scoped_items"):
            store.startup_checks("sqlite", scoped_models)

        assert check_store(schema=allowed, session_settings=lambda: {}).startup_checks(
            "sqlite", scoped_models
        ) == ("scoped_items",)

    def test_external_mode_wires_the_scoped_provider_and_the_store_s_elevation(
        self, sqlalchemy_wiring_at: SQLAlchemyWiringAt
    ) -> None:
        external = sqlalchemy_wiring_at(
            "postgresql+asyncpg://app:secret@localhost/app", Plain, mode="external"
        )
        create_all = sqlalchemy_wiring_at("sqlite+aiosqlite://", Plain)

        assert isinstance(external.elevation, SQLAlchemyStoreElevation)
        assert external.uow_factory._session_manager.has_session_settings
        assert create_all.elevation is None
        assert not create_all.uow_factory._session_manager.has_session_settings

    async def test_external_mode_validates_scope_bindings_at_startup(
        self, sqlalchemy_wiring_at: SQLAlchemyWiringAt
    ) -> None:
        wiring = sqlalchemy_wiring_at(
            "postgresql+asyncpg://app:secret@localhost/app",
            Scoped,
            mode="external",
            scopes={"holder": "request.unregistered_source"},
        )
        with pytest.raises(ConfigError, match="unregistered_source"):
            wiring.prepare_models((Scoped,))

    async def test_kernel_create_keeps_the_elevation_sink_a_module_registered(
        self, session_manager_at: SessionManagerAt
    ) -> None:
        config = convert_config(
            {"url": "sqlite+aiosqlite://"}, DatabaseConfig, strict=True, environment=None
        )
        manager = session_manager_at()
        sink = sink_for(manager, "editor")

        def register(container: LoomContainer) -> None:
            container.register_instance(ElevationSink, sink)

        with_sink = Kernel.create(config=config, use_cases=[], modules=[register])
        without_sink = Kernel.create(config=config, use_cases=[], modules=[])

        assert with_sink.container.resolve(ElevationSink) is sink
        assert without_sink.container.resolve_or_none(ElevationSink) is None

    def test_a_time_with_time_zone_column_is_refused_on_a_dialect_that_drops_its_offset(
        self,
    ) -> None:
        with pytest.raises(ConfigError, match=r"zoned_items\.closes_at.*offset"):
            check_time_zone_columns("sqlite", self._zoned())

    def test_a_time_with_time_zone_column_is_accepted_on_postgres(self) -> None:
        check_time_zone_columns("postgresql", self._zoned())

    async def test_startup_refuses_a_time_with_time_zone_column_on_another_dialect(
        self, sqlalchemy_wiring_at: SQLAlchemyWiringAt
    ) -> None:
        wiring = sqlalchemy_wiring_at("sqlite+aiosqlite://", Zoned)
        wiring.prepare_models((Zoned,))

        with pytest.raises(ConfigError, match=r"zoned_items\.closes_at"):
            await wiring.startup_checks()


class TestApplicationStartup:
    async def test_refused_startup_closes_connections(
        self,
        startup_entry: tuple[str, Callable[[Application], Awaitable[None]]],
        observed_application_at: ObservedApplicationAt,
    ) -> None:
        url, start = startup_entry
        store = {**SQLITE_STORE, "url": url, "schema": {"mode": "external"}}
        application, _, counts = observed_application_at(Plain, store)

        with pytest.raises(ConfigError, match="tables are missing: plain_items"):
            await start(application)

        assert counts == {"connect": 1, "close": 1}

    async def test_later_resource_refusing_startup_closes_connections(
        self,
        observed_application_at: ObservedApplicationAt,
        refusing_resource: Callable[[str, str], Resource],
    ) -> None:
        application, _, counts = observed_application_at(Plain, SQLITE_STORE)
        refusal = "later resource refused startup"
        application.resources += (refusing_resource("later", refusal),)
        entered = False

        with pytest.raises(ConfigError, match=refusal):
            async with application.running():
                entered = True

        assert entered is False
        assert counts == {"connect": 1, "close": 1}

    async def test_running_keeps_memory_tables_until_exit(
        self, observed_application_at: ObservedApplicationAt
    ) -> None:
        application, manager, counts = observed_application_at(Plain, SQLITE_STORE)

        async with application.running(), manager.engine.connect() as connection:
            await connection.execute(text("SELECT id FROM plain_items"))

        assert counts == {"connect": 1, "close": 1}


class TestSessionManagerStartupCheck:
    async def test_cancelled_check_keeps_its_error_when_disposal_fails(
        self,
        session_manager_at: SessionManagerAt,
        watch_pool: Callable[[AsyncEngine], Counter[str]],
    ) -> None:
        manager = session_manager_at()
        counts = watch_pool(manager.engine)
        task = asyncio.current_task()
        assert task is not None

        @event.listens_for(manager.engine.sync_engine, "engine_disposed", once=True)
        def disposed(_engine: object) -> None:
            raise RuntimeError("dispose failed")

        with pytest.raises(asyncio.CancelledError, match="^cancelled startup") as caught:
            async with manager.startup_check() as engine:
                async with engine.connect():
                    pass
                task.cancel("cancelled startup")
                await asyncio.sleep(0)

        assert caught.value.__notes__ == ["also failed to close: RuntimeError('dispose failed')"]
        assert counts == {"connect": 1, "close": 1}
