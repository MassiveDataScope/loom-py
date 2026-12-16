"""Characterisation of today's single-store unit of work (ADR 0008, T039).

Pins the behaviour a store-catalog migration must keep: a use case commits on
success, rolls back when ``execute`` raises, a nested invocation joins that one
unit of work, a read outside it sees committed rows, and post-commit actions
run only after the commit.

Of the two faults the ADR names, fault A (a repository of another engine
writing into the active session) now fails closed with ``ForeignSessionError``
until the invocation scope gives each store its own unit of work. Fault B
stays a strict xfail, reproduced on the own-session path (see that test).
"""

from __future__ import annotations

import asyncio
import contextvars
import sqlite3
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

import pytest
from sqlalchemy import event
from sqlalchemy.orm import Session

from loom.composition import Application
from loom.core.authz import Decision, Grant, Permission, Role, RoleCatalog, Scope
from loom.core.authz.elevation import ElevationFrame
from loom.core.command import Command
from loom.core.di.container import LoomContainer
from loom.core.engine.post_commit import PostCommitChannel
from loom.core.errors import ForeignSessionError
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository import CursorCodec, PageParams, RepoFor
from loom.core.stores.uow.scope import current_scope
from loom.core.use_case import Input, UseCase
from loom.core.use_case.invoker import ApplicationInvoker
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.transactional import transactional
from loom.stores.sqlalchemy.uow import (
    SQLAlchemyUnitOfWork,
    SQLAlchemyUnitOfWorkFactory,
)
from loom.testing import make
from tests.helpers.call_counts import CallCounter
from tests.helpers.composition import ExecutorCommits, Serving, composition_project, store_context
from tests.helpers.elevation import sink_for
from tests.helpers.persistence import open_session_manager_at

_RECORD = "characterisation_records"
_NOTE = "characterisation_notes"
_EXECUTE_FAILED = "execute failed after create"
_OUTER_FAILED = "outer fails after both creates"
_FAULT_B = "ADR 0008: a write to another store commits on its own, outside the unit of work"


class _Record(BaseModel):
    __tablename__ = _RECORD

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


class _Named(Command, frozen=True):
    name: str


class _Note(BaseModel):
    __tablename__ = _NOTE

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


class _NoteCommand(Command, frozen=True):
    name: str


def _sqlite_url(path: Path) -> str:
    return f"sqlite+aiosqlite:///{path}"


def _count_rows(path: Path, table: str) -> int:
    """Row count through a connection that is not the repository's."""
    with closing(sqlite3.connect(path)) as connection:
        row = connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()
    if row is None:
        raise RuntimeError(f"{table} returned no count")
    return int(row[0])


class _Create(UseCase[_Record, int]):
    async def execute(self, cmd: _Named = Input()) -> int:
        await self.main_repo.create(cmd)
        return 1


class _CreateThenFail(_Create):
    async def execute(self, cmd: _Named = Input()) -> int:
        await super().execute(cmd)
        raise RuntimeError(_EXECUTE_FAILED)


class _CreateReturningId(UseCase[_Record, int]):
    async def execute(self, cmd: _Named = Input()) -> int:
        created = await self.main_repo.create(cmd)
        return int(created.id)


class _Outer(UseCase[_Record, int]):
    def __init__(self, main_repo: RepoFor[_Record], app: ApplicationInvoker) -> None:
        super().__init__(main_repo)
        self._app = app

    async def execute(self, cmd: _Named = Input()) -> int:
        await self.main_repo.create(cmd)
        await self._app.invoke(_Create, payload={"name": "inner"})
        return 1


class _OuterThenFail(_Outer):
    async def execute(self, cmd: _Named = Input()) -> int:
        await super().execute(cmd)
        raise RuntimeError(_OUTER_FAILED)


@dataclass(frozen=True, slots=True)
class _RowsAtCommit:
    database: Path
    seen: list[int]

    def __call__(self) -> None:
        self.seen.append(_count_rows(self.database, _RECORD))

    def register(self, container: LoomContainer) -> None:
        container.register_instance(_RowsAtCommit, self)


class _CreateThenEnqueue(UseCase[_Record, int]):
    def __init__(self, main_repo: RepoFor[_Record], action: _RowsAtCommit) -> None:
        super().__init__(main_repo)
        self._action = action

    async def execute(self, cmd: _Named = Input()) -> int:
        await self.main_repo.create(cmd)
        channel = PostCommitChannel.active_channel()
        assert channel is not None
        channel.enqueue(self._action)
        return 1


class _EnqueueThenFail(_CreateThenEnqueue):
    async def execute(self, cmd: _Named = Input()) -> int:
        await super().execute(cmd)
        raise RuntimeError(_EXECUTE_FAILED)


def _compose(
    database: Path, *use_cases: type, overrides: tuple[Callable[[LoomContainer], None], ...] = ()
) -> Application:
    project = composition_project(
        store_context({"backend": "sqlalchemy", "url": _sqlite_url(database)})
    )
    application = project.compose(Serving(_Record, use_cases=use_cases, overrides=overrides))
    assert isinstance(ExecutorCommits.of(application).uow_factory(), SQLAlchemyUnitOfWorkFactory)
    return application


@pytest.fixture
def commits() -> Iterator[list[Session]]:
    committed: list[Session] = []
    record = committed.append
    event.listen(Session, "after_commit", record)
    try:
        yield committed
    finally:
        event.remove(Session, "after_commit", record)


@pytest.fixture
def opened() -> Iterator[list[object]]:
    with CallCounter(SQLAlchemyUnitOfWorkFactory.create.__code__) as calls:
        yield calls.receivers


def _session_manager(path: Path) -> SessionManager:
    return open_session_manager_at(_sqlite_url(path))


class _TwoStores(NamedTuple):
    first: SessionManager
    second: SessionManager
    first_path: Path
    second_path: Path

    async def create_schema(self) -> None:
        compiled = get_compiled(_Note)
        assert compiled is not None
        for manager in (self.first, self.second):
            async with manager.engine.begin() as connection:
                await connection.run_sync(compiled.metadata.create_all)

    async def write_both_then_fail(self) -> None:
        primary = _note_repo(self.first)
        other = _note_repo(self.second)
        async with SQLAlchemyUnitOfWork(self.first):
            await primary.create(make(_NoteCommand, name="primary"))
            await asyncio.create_task(
                other.create(make(_NoteCommand, name="other")), context=contextvars.Context()
            )
            raise RuntimeError(_OUTER_FAILED)


@pytest.fixture
async def two_stores(tmp_path: Path) -> AsyncIterator[_TwoStores]:
    compile_all(_Note)
    first_path = tmp_path / "db1.sqlite"
    second_path = tmp_path / "db2.sqlite"
    first = _session_manager(first_path)
    second = _session_manager(second_path)
    stores = _TwoStores(first, second, first_path, second_path)
    try:
        await stores.create_schema()
        yield stores
    finally:
        await first.close()
        await second.close()


def _note_repo(manager: SessionManager) -> SQLAlchemyRepository[_Note, int]:
    return SQLAlchemyRepository(
        session_manager=manager,
        model=_Note,
        cursor_codec=CursorCodec(signing="ephemeral"),
    )


class _NoteService:
    """A service boundary over one store, opening its own transaction when none is active."""

    def __init__(self, manager: SessionManager) -> None:
        self.session_manager = manager
        self._notes = _note_repo(manager)

    @transactional
    async def record(self, name: str) -> None:
        await self._notes.create(_NoteCommand(name=name))


_WRITE = Permission("rows.write")
_CATALOG = RoleCatalog((_WRITE,), (Role("editor", (_WRITE,)),))
_BOUNDARY = Scope.from_segments("b1")


class TestSingleStoreCharacterisation:
    async def test_a_use_case_that_creates_a_row_commits_it_on_success(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / "store.db"
        application = _compose(db_path, _Create)

        async with application.running():
            await application.kernel.invoker.invoke(_Create, payload={"name": "kept"})

        assert _count_rows(db_path, _RECORD) == 1

    async def test_an_exception_in_execute_after_create_rolls_the_row_back(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / "store.db"
        application = _compose(db_path, _CreateThenFail)

        async with application.running():
            with pytest.raises(RuntimeError, match=_EXECUTE_FAILED):
                await application.kernel.invoker.invoke(_CreateThenFail, payload={"name": "lost"})

        assert _count_rows(db_path, _RECORD) == 0

    async def test_a_nested_use_case_joins_the_outer_unit_of_work_and_commits_once(
        self, tmp_path: Path, commits: list[Session], opened: list[object]
    ) -> None:
        db_path = tmp_path / "store.db"
        application = _compose(db_path, _Outer, _Create)
        factory = ExecutorCommits.of(application).uow_factory()
        assert isinstance(factory, SQLAlchemyUnitOfWorkFactory)

        async with application.running():
            await application.kernel.invoker.invoke(_Outer, payload={"name": "outer"})

        assert len(opened) == 1
        assert len(commits) == 1
        assert _count_rows(db_path, _RECORD) == 2

    async def test_a_nested_write_rolls_back_when_the_outer_use_case_fails(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / "store.db"
        application = _compose(db_path, _OuterThenFail, _Create)

        async with application.running():
            with pytest.raises(RuntimeError, match=_OUTER_FAILED):
                await application.kernel.invoker.invoke(_OuterThenFail, payload={"name": "outer"})

        assert _count_rows(db_path, _RECORD) == 0

    async def test_a_read_outside_any_unit_of_work_sees_committed_rows(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / "store.db"
        application = _compose(db_path, _CreateReturningId)

        async with application.running():
            created_id = await application.kernel.invoker.invoke(
                _CreateReturningId, payload={"name": "kept"}
            )
            assert current_scope() is None
            repository = application.kernel.container.resolve_repo(_Record)
            found = await repository.get_by_id(created_id)
            page = await repository.list_paginated(make(PageParams, page=1, limit=10))

        assert found is not None
        assert found.name == "kept"
        assert [item.name for item in page.items] == ["kept"]
        assert _count_rows(db_path, _RECORD) == 1

    async def test_a_post_commit_action_runs_after_commit_and_sees_the_row(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / "store.db"
        seen: list[int] = []

        rows = make(_RowsAtCommit, database=db_path, seen=seen)
        application = _compose(db_path, _CreateThenEnqueue, overrides=(rows.register,))

        async with application.running():
            await application.kernel.invoker.invoke(_CreateThenEnqueue, payload={"name": "kept"})

        assert seen == [1]

    async def test_a_post_commit_action_does_not_run_when_execute_raises(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / "store.db"
        seen: list[int] = []
        rows = make(_RowsAtCommit, database=db_path, seen=seen)
        application = _compose(db_path, _EnqueueThenFail, overrides=(rows.register,))

        async with application.running():
            with pytest.raises(RuntimeError, match=_EXECUTE_FAILED):
                await application.kernel.invoker.invoke(_EnqueueThenFail, payload={"name": "lost"})

        assert seen == []
        assert _count_rows(db_path, _RECORD) == 0

    async def test_a_repository_of_another_engine_refuses_the_active_session(
        self,
        two_stores: _TwoStores,
    ) -> None:
        first, second, first_path, second_path = two_stores
        other = _note_repo(second)

        note = _NoteCommand(name="audit")
        async with SQLAlchemyUnitOfWork(first):
            with pytest.raises(
                ForeignSessionError, match="cannot join the active session"
            ) as raised:
                await other.create(note)

        assert raised.value.code == "foreign_session"
        assert (_count_rows(first_path, _NOTE), _count_rows(second_path, _NOTE)) == (0, 0)

    async def test_a_transactional_service_of_another_store_refuses_the_active_session(
        self,
        two_stores: _TwoStores,
    ) -> None:
        first, second, first_path, second_path = two_stores
        service = _NoteService(second)

        async with SQLAlchemyUnitOfWork(first):
            with pytest.raises(ForeignSessionError, match="cannot join the active session"):
                await service.record("audit")

        assert (_count_rows(first_path, _NOTE), _count_rows(second_path, _NOTE)) == (0, 0)

    async def test_an_elevation_sink_of_another_store_refuses_to_set_a_flag(
        self,
        two_stores: _TwoStores,
    ) -> None:
        first, second, _, _ = two_stores
        sink = sink_for(second, "editor")

        async with SQLAlchemyUnitOfWork(first):
            with pytest.raises(ForeignSessionError, match="cannot join the active session"):
                await sink.set_flag("editor")

    async def test_an_elevation_sink_of_another_store_refuses_its_transaction(
        self,
        two_stores: _TwoStores,
    ) -> None:
        first, second, _, _ = two_stores
        sink = sink_for(second, "editor")
        editor = frozenset({"editor"})

        async with SQLAlchemyUnitOfWork(first):
            with pytest.raises(ForeignSessionError, match="cannot join the active session"):
                sink.in_transaction(editor)

    @pytest.mark.usefixtures("elevation_product")
    async def test_an_elevation_refused_by_another_store_leaves_the_scope_unelevated(
        self,
        two_stores: _TwoStores,
    ) -> None:
        first, second, _, _ = two_stores
        decision = make(
            Decision,
            is_allowed=True,
            grant=make(Grant, subject="ana", role="editor", scope=_BOUNDARY),
        )

        async with (
            SQLAlchemyUnitOfWork(first),
            ElevationFrame.open(owns_transaction=False, sink=sink_for(second, "editor")),
        ):
            with pytest.raises(ForeignSessionError, match="cannot join the active session"):
                await ElevationFrame.current().elevate(
                    "editor", decision, at=_BOUNDARY, catalog=_CATALOG
                )
            assert ElevationFrame.active_scopes() == frozenset()

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=_FAULT_B)
    async def test_a_write_outside_the_active_session_does_not_commit_on_its_own(
        self,
        two_stores: _TwoStores,
    ) -> None:
        # Inside SQLAlchemyUnitOfWork on the first engine a repository of the
        # second engine refuses the active session (fault A fails closed), so the
        # literal shape of fault B never writes. The own-session path is
        # SQLAlchemyRepository._session_scope -> session_manager.session() ->
        # commit(), and it runs only when no active session is bound. A task
        # started with a fresh contextvars.Context() is that path: it stands in
        # for a store with its own context variable ("one context variable per
        # backend" in ADR 0008). The first engine's row must still roll back.
        _, _, first_path, second_path = two_stores

        with pytest.raises(RuntimeError, match=_OUTER_FAILED):
            await two_stores.write_both_then_fail()

        in_first = _count_rows(first_path, _NOTE)
        in_second = _count_rows(second_path, _NOTE)
        if in_first != 0:
            raise RuntimeError(f"db1 kept {in_first} row(s) after rollback")
        assert in_second == 0
