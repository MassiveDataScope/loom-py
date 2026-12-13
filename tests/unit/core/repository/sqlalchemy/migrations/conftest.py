from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterator, Mapping

import pytest
from sqlalchemy import Connection, Engine, MetaData, event

from loom.core.model.redaction import Dsn
from loom.core.stores.database import DatabaseConfig, SchemaConfig
from loom.core.stores.migrations import RevisionKind
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations.revision_line import RevisionLine, StructureLine
from loom.stores.sqlalchemy.migrations.session import MigrationSession
from loom.stores.sqlalchemy.rls import BootstrapConfig, DatabaseRoles, DatabaseUser, SchemaNames
from loom.stores.sqlalchemy.rls.schema_guard import GuardPurpose, SchemaGuard
from loom.stores.sqlalchemy.schema import compile_all, scoped_tables
from loom.stores.sqlalchemy.scoped_ddl import (
    DEFAULT_LOCK_TIMEOUT,
    DEFAULT_STATEMENT_TIMEOUT,
    SCHEMA_KEY,
)

SCHEMA = "s1"

StoreBuilder = Callable[..., StoreSchema]


ROLLBACK = "ROLLBACK"
COMMIT = "COMMIT"


class StatementRecorder:
    """A connection that records each statement's text, rollback and commit in order.

    Every query answers with ``row``.
    """

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.row: tuple[str, str] = ("s1_owner", SCHEMA)
        self.invalidated = False

    def execute(self, statement: object, parameters: object = None) -> StatementRecorder:
        del parameters
        self.statements.append(str(statement))
        return self

    def one(self) -> tuple[str, str]:
        return self.row

    def rollback(self) -> None:
        self.statements.append(ROLLBACK)

    def commit(self) -> None:
        self.statements.append(COMMIT)


@pytest.fixture
def settings() -> list[str]:
    return []


@pytest.fixture
def sqlite_connection(sqlite_engine: Engine, settings: list[str]) -> Iterator[Connection]:
    """Provide a connection whose set_config records the setting each call names."""

    @event.listens_for(sqlite_engine, "connect")
    def register(dbapi: sqlite3.Connection, _record: object) -> None:
        dbapi.create_function("set_config", 3, lambda name, *_: settings.append(name))

    with sqlite_engine.connect() as connection:
        yield connection


@pytest.fixture
def connection() -> StatementRecorder:
    return StatementRecorder()


@pytest.fixture
def session(connection: StatementRecorder) -> MigrationSession:
    return MigrationSession(connection, SCHEMA, DEFAULT_LOCK_TIMEOUT, DEFAULT_STATEMENT_TIMEOUT)


@pytest.fixture
def build_store() -> StoreBuilder:
    """Build the guarded store ``s1`` over ``models``, whose scopes come from ``scope_sources``."""

    def build(*models: type, scope_sources: Mapping[str, str] | None = None) -> StoreSchema:
        metadata = MetaData()
        metadata.info[SCHEMA_KEY] = SCHEMA
        compile_all(*models, metadata=metadata)
        return StoreSchema(
            models=models,
            metadata=metadata,
            database=DatabaseConfig(
                url=Dsn("postgresql+asyncpg://u:p@localhost/db"),
                schema=SchemaConfig(mode="external", name=SCHEMA),
            ),
            bootstrap=BootstrapConfig(
                schema=SCHEMA,
                roles=DatabaseRoles(owner="s1_owner", migrator="s1_migrator"),
                database_users={"s1_rw": DatabaseUser(login=True, access="write")},
                names=SchemaNames.derived(SCHEMA),
            ),
            scoped=scoped_tables(metadata),
            scope_sources=scope_sources or {},
        )

    return build


@pytest.fixture
def guard(build_store: StoreBuilder) -> SchemaGuard:
    return SchemaGuard.from_store(build_store(), purpose=GuardPurpose.MIGRATIONS)


@pytest.fixture
def structure_line(build_store: StoreBuilder) -> StructureLine:
    return StructureLine(build_store(), read_only=False)


@pytest.fixture
def line(build_store: StoreBuilder) -> RevisionLine:
    return RevisionLine.from_store(build_store(), RevisionKind.STRUCTURE, read_only=False)
