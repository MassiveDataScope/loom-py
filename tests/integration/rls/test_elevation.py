"""Elevation against a real Postgres (T017): sequences S1 and S2 of the data model."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest
from sqlalchemy import CursorResult, text

from loom.core.authz import ElevableScope, Scope
from loom.core.authz.elevation import ElevationFrame
from loom.core.identity import Identity, IdentityContext
from loom.stores.sqlalchemy.rls import DeferredScopedSettings
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make
from tests.helpers.elevation import sink_for
from tests.helpers.persistence import open_session_manager_at
from tests.integration.agnosticism import notes
from tests.integration.rls.conftest import (
    DECISION,
    FLAG,
    U1,
    BootstrapFactory,
    NestedObservation,
    NotesPolicy,
    application_for,
    seed_notes,
)

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("notes_wiring")]


class TestElevationFlag:
    async def test_read_then_authorize_sets_the_flag_on_the_open_transaction_and_commit_ends_it(
        self, scoped_database: BootstrapFactory, tmp_path: Path, notes_policy: NotesPolicy
    ) -> None:
        database = await scoped_database(notes.SCHEMA)
        application = application_for(notes, database, tmp_path)
        await application.create_tables(database.migrator)
        await seed_notes(database.bypass)

        manager = open_session_manager_at(
            database.write,
            session_settings=DeferredScopedSettings.from_schema(application).provider(
                application.scoped
            ),
        )
        try:
            with IdentityContext.as_transport_caller(make(Identity, subject=U1)):
                async with SQLAlchemyUnitOfWork(manager):
                    session = manager.active_session
                    assert session is not None
                    async with ElevationFrame.open(
                        owns_transaction=True, sink=sink_for(manager, "editor")
                    ):
                        assert (
                            await session.execute(text("SELECT count(*) FROM notes"))
                        ).scalar() == 2
                        assert (await session.execute(text(FLAG))).scalar() == ""

                        await make(ElevableScope, scope="editor", policy=notes_policy).elevate(
                            DECISION, at=Scope.from_segments(U1)
                        )

                        assert (await session.execute(text(FLAG))).scalar() == "on"
                        update = text("UPDATE notes SET body = 'edited' WHERE editor = 'bob'")
                        assert cast(CursorResult[Any], await session.execute(update)).rowcount == 1
                        await session.commit()

                async with manager.session() as session:
                    assert (await session.execute(text(FLAG))).scalar() == ""
                    edited = text("SELECT count(*) FROM notes WHERE body = 'edited'")
                    assert (await session.execute(edited)).scalar() == 1
        finally:
            await manager.close()

    async def test_elevation_without_an_open_transaction_arrives_with_the_next_one(
        self, scoped_database: BootstrapFactory, tmp_path: Path, notes_policy: NotesPolicy
    ) -> None:
        database = await scoped_database("notes_later")
        application = application_for(notes, database, tmp_path, schema="notes_later")
        await application.create_tables(database.migrator)
        await seed_notes(database.bypass)

        manager = open_session_manager_at(
            database.write,
            session_settings=DeferredScopedSettings.from_schema(application).provider(
                application.scoped
            ),
        )
        try:
            with IdentityContext.as_transport_caller(make(Identity, subject=U1)):
                async with ElevationFrame.open(
                    owns_transaction=True, sink=sink_for(manager, "editor")
                ):
                    await make(ElevableScope, scope="editor", policy=notes_policy).elevate(
                        DECISION, at=Scope.from_segments(U1)
                    )
                    async with manager.session() as session:
                        assert (await session.execute(text(FLAG))).scalar() == "on"
        finally:
            await manager.close()


class TestANestedExecutionThatElevates:
    """F1: clearing a nested frame's flag must never invalidate the outer invocation's session."""

    def test_its_flag_is_on_inside_the_nested_frame(self, nested: NestedObservation) -> None:
        assert nested.flag_inside == "on"

    def test_its_flag_is_cleared_when_the_nested_frame_closes(
        self, nested: NestedObservation
    ) -> None:
        assert nested.flag_after == ""

    def test_the_outer_transaction_keeps_its_connection(self, nested: NestedObservation) -> None:
        assert nested.pid_after == nested.pid_before

    def test_the_writes_before_and_after_it_both_commit(self, nested: NestedObservation) -> None:
        assert nested.bodies == ("after nested", "before nested")
