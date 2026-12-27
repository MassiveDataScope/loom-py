from __future__ import annotations

import datetime as dt
import sqlite3
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import replace
from pathlib import Path

import msgspec
import pytest
import yaml
from alembic.operations import ops
from sqlalchemy import Column, Connection, Engine, MetaData, event
from sqlalchemy import Text as SqlText

from loom.core.model import BaseModel, ColumnField, Privilege, RowScoped, ScopedField
from loom.core.model.redaction import Dsn
from loom.core.model.types import DateTime, Integer, String, Text
from loom.core.stores.database import DatabaseConfig, SchemaConfig
from loom.core.stores.migrations import RevisionKind
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations import ScopeProtectionRewriter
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
from loom.testing import make

SCHEMA = "s1"
ENGINE = "tests.integration.rls.apps.crawl_engine"
SHOP = "tests.integration.rls.apps.crawl_shop"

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
    return make(
        MigrationSession,
        connection=connection,
        schema=SCHEMA,
        lock_timeout=DEFAULT_LOCK_TIMEOUT,
        statement_timeout=DEFAULT_STATEMENT_TIMEOUT,
    )


@pytest.fixture
def build_store() -> StoreBuilder:
    """Build the guarded store ``s1`` over ``models``, whose scopes come from ``scope_sources``."""

    def build(*models: type, scope_sources: Mapping[str, str] | None = None) -> StoreSchema:
        metadata = MetaData()
        metadata.info[SCHEMA_KEY] = SCHEMA
        compile_all(*models, metadata=metadata)
        return make(
            StoreSchema,
            models=models,
            metadata=metadata,
            database=make(
                DatabaseConfig,
                url=Dsn("postgresql+asyncpg://u:p@localhost/db"),
                schema=make(SchemaConfig, mode="external", name=SCHEMA),
            ),
            bootstrap=make(
                BootstrapConfig,
                schema=SCHEMA,
                roles=make(DatabaseRoles, owner="s1_owner", migrator="s1_migrator"),
                database_users={"s1_rw": make(DatabaseUser, login=True, access="write")},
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
    return make(StructureLine, store=build_store(), read_only=False)


@pytest.fixture
def line(build_store: StoreBuilder) -> RevisionLine:
    return RevisionLine.from_store(build_store(), RevisionKind.STRUCTURE, read_only=False)


class Note(BaseModel, RowScoped):
    __tablename__ = "notes"
    key: str = ScopedField(String(36), primary_key=True, scope="holder")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    editor: str = ScopedField(Text, scope="editor", on="write", elevable=True)
    body: str = ColumnField(Text)


class Kind(BaseModel):
    __tablename__ = "kinds"
    __privileges__ = {"readers": frozenset({Privilege.SELECT})}
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    name: str = ColumnField(Text)


@pytest.fixture
def hook_store(build_store: StoreBuilder) -> StoreSchema:
    return build_store(
        Note, Kind, scope_sources={"holder": "identity.subject", "editor": "request.editor"}
    )


class Event(BaseModel, RowScoped):
    __tablename__ = "events"
    __scope_privileges__ = frozenset({Privilege.SELECT})
    __partition_by__ = ("RANGE", "at")
    owner_id: str = ScopedField(String(36), primary_key=True, scope="owner")
    at: dt.datetime = ColumnField(DateTime(), primary_key=True)
    kind: str = ColumnField(Text)


@pytest.fixture
def partition_store(build_store: StoreBuilder) -> StoreSchema:
    return build_store(Event, scope_sources={"owner": "identity.subject"})


@pytest.fixture
def rewrite(
    request: pytest.FixtureRequest,
) -> Callable[
    [Sequence[ops.MigrateOperation], Sequence[ops.MigrateOperation]], ops.MigrationScript
]:
    rewriter = ScopeProtectionRewriter(
        request.getfixturevalue(getattr(request, "param", "hook_store"))
    )

    def apply(
        upgrade: Sequence[ops.MigrateOperation], downgrade: Sequence[ops.MigrateOperation]
    ) -> ops.MigrationScript:
        script = ops.MigrationScript(
            "abc123", ops.UpgradeOps(list(upgrade)), ops.DowngradeOps(list(downgrade))
        )
        rewriter(None, ("head",), [script])
        return script

    return apply


@pytest.fixture
def scope_change(rewrite: Callable[..., ops.MigrationScript]) -> ops.MigrationScript:
    add = ops.AddColumnOp("notes", Column("editor", SqlText(), nullable=False))
    drop = ops.DropColumnOp("notes", "editor")
    return rewrite([ops.ModifyTableOps("notes", [add])], [ops.ModifyTableOps("notes", [drop])])


@pytest.fixture
def grouped_store(build_store: StoreBuilder) -> StoreSchema:
    """The store ``s1`` whose structure the ``engine`` and ``shop`` trees migrate."""
    store = build_store()
    groups = [
        {"name": name, "script_location": name, "version_table": f"v_{name}", "models": [name]}
        for name in ("engine", "shop")
    ]
    schema = msgspec.convert({"name": SCHEMA, "migrations": groups}, SchemaConfig)
    return replace(store, database=msgspec.structs.replace(store.database, schema=schema))


@pytest.fixture
def ungrouped_config(tmp_path: Path) -> Path:
    """A configuration whose only migration group holds the engine's models and not the shop's."""
    group = {"name": "engine", "script_location": "e", "version_table": "v", "models": [ENGINE]}
    store = {
        "backend": "sqlalchemy",
        "url": "postgresql+asyncpg://u:p@localhost/db",
        "schema": {"scopes": {"company": "identity.company"}, "migrations": [group]},
    }
    document = {
        "app": {"name": "crawl", "packages": [ENGINE, SHOP]},
        "stores": {"default": store, "settings": {"cursors": {"signing": "ephemeral"}}},
    }
    path = tmp_path / "crawl.yaml"
    path.write_text(yaml.safe_dump(document))
    return path
