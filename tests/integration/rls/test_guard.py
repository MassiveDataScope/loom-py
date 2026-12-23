"""The per-schema guard against a real Postgres (T013).

Every scenario here is one line of the gate evidence reproduced through
loom's API: the bootstrap is applied with ``GuardBootstrap.apply`` and the guard
functions are exercised exactly as a product would exercise them.
"""

from __future__ import annotations

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from loom.core.model.redaction import Dsn
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy.rls import (
    BootstrapConfig,
    DatabaseRoles,
    DatabaseUser,
    GuardBootstrap,
    SchemaNames,
)
from loom.testing import make
from tests.integration.rls.conftest import BootstrapFactory, ScopedDatabase, UserConnection

pytestmark = pytest.mark.integration


class TestGuard:
    async def test_the_bootstrap_applies_and_every_user_logs_in_with_its_scram_password(
        self,
        scoped_database: BootstrapFactory,
    ) -> None:
        database: ScopedDatabase = await scoped_database("guard_a")

        for user in (
            database.migrator_user,
            database.read_user,
            database.write_user,
            database.bypass_user,
        ):
            assert await user.scalar("SELECT 1") == 1

        protect = "loom_guard_guard_a.protect_scoped_table(regclass,jsonb,text[])"
        assert await database.superuser_user.scalar(
            f"SELECT to_regprocedure('{protect}') IS NOT NULL"
        )
        triggers = "SELECT count(*) FROM pg_event_trigger WHERE evtname LIKE 'loom_guard_guard_a_%'"
        assert await database.superuser_user.scalar(triggers) == 2

    async def test_the_bootstrap_is_idempotent(
        self, scoped_database: BootstrapFactory, database_uri: str
    ) -> None:
        database = await scoped_database("guard_b")
        roles = "SELECT count(*) FROM pg_roles WHERE rolname LIKE 'guard_b%'"
        before = await database.superuser_user.scalar(roles)

        await make(
            GuardBootstrap,
            config=BootstrapConfig(
                schema="guard_b",
                roles=DatabaseRoles(owner="guard_b_owner", migrator="guard_b_migrator"),
                database_users={
                    "guard_b_ro": DatabaseUser(login=True, access="read"),
                    "guard_b_rw": DatabaseUser(login=True, access="write"),
                    "guard_b_ops": DatabaseUser(login=True, access="bypass"),
                },
                names=SchemaNames.derived("guard_b"),
            ),
        ).apply(DatabaseConfig(url=Dsn(database_uri)), passwords={})

        assert await database.superuser_user.scalar(roles) == before
        assert await database.read_user.scalar("SELECT 1") == 1

    async def test_an_existing_role_is_never_adopted(
        self, database_uri: str, created_roles: set[str]
    ) -> None:
        created_roles.add("guard_c_ro")
        engine = create_async_engine(database_uri, poolclass=NullPool, isolation_level="AUTOCOMMIT")
        try:
            async with engine.connect() as conn:
                await conn.execute(text("DROP ROLE IF EXISTS guard_c_ro"))
                await conn.execute(text("CREATE ROLE guard_c_ro LOGIN BYPASSRLS"))
        finally:
            await engine.dispose()

        bootstrap_config = BootstrapConfig(
            schema="guard_c",
            roles=DatabaseRoles(owner="guard_c_owner", migrator="guard_c_migrator"),
            database_users={"guard_c_ro": DatabaseUser(login=True, access="read")},
            names=SchemaNames.derived("guard_c"),
        )

        bootstrap = make(GuardBootstrap, config=bootstrap_config)
        database = DatabaseConfig(url=Dsn(database_uri))

        with pytest.raises(asyncpg.PostgresError) as failure:
            await bootstrap.apply(database, passwords={})

        assert failure.value.sqlstate == "42501"
        assert "never adopts a role" in str(failure.value)
        guard = "SELECT to_regnamespace('loom_guard_guard_c')"
        assert await make(UserConnection, url=database_uri).scalar(guard) is None

    async def test_a_recorded_role_whose_attributes_changed_is_refused_on_rerun(
        self,
        scoped_database: BootstrapFactory,
    ) -> None:
        database = await scoped_database("guard_d")
        engine = create_async_engine(database.superuser, poolclass=NullPool)
        try:
            async with engine.begin() as conn:
                await conn.execute(text("ALTER ROLE guard_d_ro BYPASSRLS"))
        finally:
            await engine.dispose()

        with pytest.raises(asyncpg.InsufficientPrivilegeError, match="different attributes"):
            await scoped_database("guard_d")
