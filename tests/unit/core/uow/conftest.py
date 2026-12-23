"""Arrangements for the unit-of-work suite.

The session double and the recording session manager come from the shared
``tests/unit/core`` conftest; only what the unit-of-work tests alone need
lives here.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import ClassVar

import pytest

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.uow.coordinator import OrderedCommits, Participant
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.testing import make

from ..conftest import RecordingSession, RecordingSessionManager
from ._coordinator_fakes import AutocommitStore, Factory, Ledger, PhasedStore, ThirdPartyStore

S0, S1 = StoreKey("s0"), StoreKey("s1")

EnlistScope = Callable[
    [tuple[StoreKey, ...]], Awaitable[tuple[InvocationScope, dict[StoreKey, PhasedStore]]]
]
LookupInChildTask = Callable[[InvocationScope, StoreKey, bool], Awaitable[list[Participant | None]]]


class RecordingUnitOfWork:
    """A unit of work that records how the executor drives it."""

    is_transactional: ClassVar[bool] = True

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.exits: list[tuple[object, object, object]] = []

    async def begin(self) -> None:
        self.calls.append("begin")

    async def commit(self) -> None:
        self.calls.append("commit")

    async def rollback(self) -> None:
        self.calls.append("rollback")

    async def __aenter__(self) -> RecordingUnitOfWork:
        self.calls.append("enter")
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.calls.append("exit")
        self.exits.append((exc[0], exc[1], exc[2]))


class RecordingUnitOfWorkFactory:
    """A factory that keeps every unit of work it creates."""

    def __init__(self) -> None:
        self.created: list[RecordingUnitOfWork] = []

    def create(self) -> RecordingUnitOfWork:
        uow = RecordingUnitOfWork()
        self.created.append(uow)
        return uow


@pytest.fixture
def uow_factory() -> RecordingUnitOfWorkFactory:
    """The unit-of-work factory of the default store, recording what it creates."""
    return RecordingUnitOfWorkFactory()


@pytest.fixture
def executor(uow_factory: RecordingUnitOfWorkFactory) -> UseCaseExecutor:
    """An executor whose default store opens units of work from :func:`uow_factory`."""
    return UseCaseExecutor(
        UseCaseCompiler(), coordinator=OrderedCommits({DEFAULT_STORE: uow_factory})
    )


@pytest.fixture
def executor_without_stores() -> UseCaseExecutor:
    """An executor with no coordinator: it runs every use case outside a unit of work."""
    return UseCaseExecutor(UseCaseCompiler())


@dataclass(frozen=True)
class SessionPair:
    """A session double together with the recording manager that hands it out."""

    session: RecordingSession
    manager: RecordingSessionManager


@pytest.fixture
def broken_rollback(session_double: RecordingSession) -> SessionPair:
    """A session whose ``rollback`` fails, with the manager that hands it out."""
    session_double.fail_on("rollback", ConnectionError("pool gone"))
    return SessionPair(session=session_double, manager=RecordingSessionManager(session_double))


def ordered_commits(*stores: PhasedStore | ThirdPartyStore) -> OrderedCommits:
    """Compose the coordinator from the prepared store doubles."""
    return OrderedCommits({store.key: Factory(store) for store in stores})


@pytest.fixture
async def autocommit_scope() -> Callable[[], InvocationScope]:
    """Enlist both stores and let the test task take ownership of the scope."""
    ledger = make(Ledger)
    coordinator = ordered_commits(PhasedStore(S0, ledger), AutocommitStore(S1, ledger))
    scope = InvocationScope(None, coordinator)
    for key in (S0, S1):
        await coordinator.enlist(scope, key)
    scope.frames.append(make(Frame, primary=S0, joined=frozenset({S1})))

    def own_scope() -> InvocationScope:
        scope.owner_task = asyncio.current_task()
        return scope

    return own_scope


@pytest.fixture
def enlisted_scope() -> EnlistScope:
    """Build and enlist a scope in the task that calls the factory."""

    async def enlist(
        keys: tuple[StoreKey, ...],
    ) -> tuple[InvocationScope, dict[StoreKey, PhasedStore]]:
        stores = make(Ledger).phased_stores(*keys)
        coordinator = ordered_commits(*stores.values())
        scope = InvocationScope(asyncio.current_task(), coordinator)
        for key in keys:
            await coordinator.enlist(scope, key)
        scope.frames.append(make(Frame, primary=keys[0], joined=frozenset(keys)))
        return scope, stores

    return enlist


@pytest.fixture
def lookup_in_child_task() -> LookupInChildTask:
    """Run a participant lookup in a child task of the scope owner."""

    async def gather_lookup(
        scope: InvocationScope, key: StoreKey, write: bool
    ) -> list[Participant | None]:
        async def lookup() -> Participant | None:
            return scope.participant_for(key, object(), write=write)

        return await asyncio.gather(asyncio.create_task(lookup()))

    return gather_lookup
