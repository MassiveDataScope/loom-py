from __future__ import annotations

from collections.abc import Callable, Mapping

import pytest
from sqlalchemy import MetaData

from loom.core.model.redaction import Dsn
from loom.core.stores.database import DatabaseConfig, SchemaConfig
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.rls import BootstrapConfig, DatabaseRoles, DatabaseUser, SchemaNames
from loom.stores.sqlalchemy.schema import compile_all, scoped_tables
from loom.stores.sqlalchemy.scoped_ddl import SCHEMA_KEY

SCHEMA = "s1"

StoreBuilder = Callable[..., StoreSchema]


class StatementRecorder:
    """A connection that records each statement's text and answers every query with ``row``."""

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
        pass

    def commit(self) -> None:
        pass


@pytest.fixture
def connection() -> StatementRecorder:
    return StatementRecorder()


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
