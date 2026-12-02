"""The one migrator rule, through each command that applies it.

Each test bootstraps a fresh schema, breaks one clause of the rule and runs the
command once; every command refuses with the same ``ConfigError``.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import secrets
from dataclasses import replace
from pathlib import Path
from typing import Protocol

import pytest
from alembic import command

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.rls import DatabaseRoles, create_schema, ensure_range_partitions
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS
from loom.testing import make
from tests.integration.agnosticism import journal, notes
from tests.integration.rls.conftest import BootstrapFactory, Trees, application_for, execute

pytestmark = pytest.mark.integration

JAN = dt.date(2026, 1, 1)
FEB = dt.date(2026, 2, 1)


class MigratorCommand(Protocol):
    async def __call__(
        self, url: str, application: StoreSchema, model: type, tmp_path: Path
    ) -> object: ...


async def _create_schema(url: str, application: StoreSchema, model: type, tmp_path: Path) -> None:
    await create_schema(url, application)


async def _migrations(url: str, application: StoreSchema, model: type, tmp_path: Path) -> None:
    trees = Trees(tmp_path, application)
    config = trees.config(trees.structural, url)
    await asyncio.to_thread(command.revision, config, "noop")
    await asyncio.to_thread(command.upgrade, config, "head")


async def _partitions(url: str, application: StoreSchema, model: type, tmp_path: Path) -> None:
    await ensure_range_partitions(url, application, model, JAN, FEB)


COMMANDS = pytest.mark.parametrize(
    "run",
    [
        pytest.param(_create_schema, id="create_schema"),
        pytest.param(_migrations, id="migrations"),
        pytest.param(_partitions, id="partitions"),
    ],
)


@pytest.fixture
def schema() -> str:
    return f"rule_{secrets.token_hex(3)}"


@COMMANDS
class TestMigratorRule:
    async def test_a_login_that_does_not_act_as_the_owner_is_refused(
        self, scoped_database: BootstrapFactory, tmp_path: Path, schema: str, run: MigratorCommand
    ) -> None:
        database = await scoped_database(schema)
        application = application_for(notes, database, tmp_path, schema=schema)

        with pytest.raises(ConfigError, match=f"must act as '{schema}_owner' inside schema"):
            await run(database.write, application, notes.NoteEvent, tmp_path)

    async def test_a_disabled_guard_event_trigger_is_refused(
        self, scoped_database: BootstrapFactory, tmp_path: Path, schema: str, run: MigratorCommand
    ) -> None:
        database = await scoped_database(schema)
        application = application_for(notes, database, tmp_path, schema=schema)
        await execute(database.superuser, f"ALTER EVENT TRIGGER loom_guard_{schema}_ddl DISABLE")
        refusal = rf"missing or disabled event triggers \['loom_guard_{schema}_ddl'\]"

        with pytest.raises(ConfigError, match=refusal):
            await run(database.migrator, application, notes.NoteEvent, tmp_path)

    async def test_an_audited_store_on_a_guard_without_the_audit_log_is_refused(
        self, scoped_database: BootstrapFactory, tmp_path: Path, schema: str, run: MigratorCommand
    ) -> None:
        database = await scoped_database(schema, revisions=GUARD_REVISIONS.as_of(2))
        application = application_for(journal, database, tmp_path, schema=schema)

        with pytest.raises(ConfigError, match="guard revision pending"):
            await run(database.migrator, application, journal.Entry, tmp_path)

    async def test_a_hand_built_bootstrap_with_shared_roles_is_refused_by_name(
        self, scoped_database: BootstrapFactory, tmp_path: Path, schema: str, run: MigratorCommand
    ) -> None:
        database = await scoped_database(schema)
        application = application_for(notes, database, tmp_path, schema=schema)
        roles = make(DatabaseRoles, owner=f"{schema}_owner", migrator=f"{schema}_owner")
        shared = replace(application, bootstrap=replace(application.bootstrap, roles=roles))

        with pytest.raises(ConfigError, match=r"\.schema: database roles must have distinct"):
            await run(database.migrator, shared, notes.NoteEvent, tmp_path)
