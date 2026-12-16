"""The real elevation sink, driven by elevation frames, through the invocation scope checkpoint.

A phased unit of work of the default store holds a recording session, so
every flag the sink sets or clears goes through ``participant_for`` and its
owner-task check exactly as it does against Postgres, without one.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, ClassVar

import pytest

from loom.core.authz import Decision, ElevableScope, Grant, Permission, Role, RoleCatalog, Scope
from loom.core.authz.elevation import ElevationFrame
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.abc import UnitOfWork
from loom.core.stores.uow.coordinator import OrderedCommits, PhysicalStore
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.helpers.elevation import sink_for
from tests.helpers.persistence import SessionManagerAt

WRITE = Permission("rows.write")
CATALOG = RoleCatalog((WRITE,), (Role("editor", (WRITE,)),))
BOUNDARY = Scope.from_segments("b1")
ON = {"loom.scope.editor.any": "on"}
CLEARED = {"loom.scope.editor.any": ""}


@dataclass
class _RecordingSession:
    """Stands in for the participant's ``AsyncSession``: records the settings it is sent."""

    settings: list[Mapping[str, str]] = field(default_factory=list)
    invalidated: int = 0
    clearing: asyncio.Event = field(default_factory=asyncio.Event)
    """Set once a clearing statement has started."""
    release: asyncio.Event | None = None
    """When given, a clearing statement waits for it before it is recorded."""
    fail_clearing: bool = False
    """A clearing statement raises once released, as a dropped connection would."""
    elevated: asyncio.Event = field(default_factory=asyncio.Event)
    """Set once the nested execution has elevated and holds."""

    def in_transaction(self) -> bool:
        return True

    async def execute(self, statement: object, parameters: Mapping[str, str]) -> None:
        del statement
        values: dict[str, str] = json.loads(parameters["settings"])
        if "" in values.values():
            self.clearing.set()
            if self.release is not None:
                await self.release.wait()
            if self.fail_clearing:
                raise ConnectionError("connection lost")
        self.settings.append(values)

    async def invalidate(self) -> None:
        self.invalidated += 1


class _PhasedUnitOfWork:
    """A phased unit of work of ``owner`` whose session is ``session``."""

    is_transactional: ClassVar[bool] = True
    is_phased: ClassVar[bool] = True

    def __init__(
        self, owner: SessionManager, session: _RecordingSession, editor_scope: ElevableScope
    ) -> None:
        self.owner = owner
        self.session = session
        self.editor_scope = editor_scope
        self.physical = PhysicalStore(backend="sqlalchemy", target="recording")

    async def begin(self) -> None:
        return None

    async def flush(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def __aenter__(self) -> _PhasedUnitOfWork:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def nested_elevation(self, *, hold: bool = False) -> None:
        """An outer execution owning the transaction, and a nested one that elevates ``editor``.

        With ``hold`` the nested execution waits, to be cancelled, before it returns.
        """
        decision = make(
            Decision,
            is_allowed=True,
            grant=make(Grant, subject="ana", role="editor", scope=BOUNDARY),
        )
        sink = sink_for(self.owner, "editor")
        unit_of_work: Any = self
        coordinator = OrderedCommits({DEFAULT_STORE: _Given(unit_of_work)})
        async with (
            ElevationFrame.open(owns_transaction=True, sink=sink),
            InvocationScope.open(coordinator) as scope,
            scope.frame(Frame(DEFAULT_STORE)),
            ElevationFrame.open(owns_transaction=False, sink=sink),
        ):
            await self.editor_scope.elevate(decision, at=BOUNDARY, catalog=CATALOG)
            if hold:
                self.session.elevated.set()
                await asyncio.sleep(10)

    async def cancelled_twice_while_clearing(self) -> tuple[bool, list[Mapping[str, str]]]:
        """Cancel the execution, then again while its flag is being cleared; release the clearing.

        Returns:
            Whether the execution was still unwinding before the release, and the
            settings recorded by then.
        """
        task = asyncio.create_task(self.nested_elevation(hold=True))
        async with asyncio.timeout(1):
            await self.session.elevated.wait()
        task.cancel()
        async with asyncio.timeout(1):
            await self.session.clearing.wait()
        task.cancel()
        for _ in range(5):
            await asyncio.sleep(0)
        unwinding = not task.done()
        seen = list(self.session.settings)
        assert self.session.release is not None
        self.session.release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        return unwinding, seen


@dataclass(frozen=True)
class _Given:
    unit_of_work: UnitOfWork

    def create(self) -> UnitOfWork:
        return self.unit_of_work


@pytest.fixture
def manager(session_manager_at: SessionManagerAt) -> SessionManager:
    return session_manager_at()


class TestClosingANestedFrame:
    async def test_it_clears_the_flag_on_the_owner_s_session(
        self, manager: SessionManager, editor_scope: ElevableScope
    ) -> None:
        session = _RecordingSession()

        await _PhasedUnitOfWork(manager, session, editor_scope).nested_elevation()

        assert session.settings == [ON, CLEARED]

    async def test_it_never_invalidates_the_owner_s_session(
        self, manager: SessionManager, editor_scope: ElevableScope
    ) -> None:
        session = _RecordingSession()

        await _PhasedUnitOfWork(manager, session, editor_scope).nested_elevation()

        assert session.invalidated == 0


class TestASecondCancellationWhileClearing:
    async def test_the_execution_waits_for_the_clearing(
        self, manager: SessionManager, editor_scope: ElevableScope
    ) -> None:
        session = _RecordingSession(release=asyncio.Event())

        unwinding, _ = await _PhasedUnitOfWork(
            manager, session, editor_scope
        ).cancelled_twice_while_clearing()

        assert unwinding is True

    async def test_nothing_is_cleared_until_the_statement_is_released(
        self, manager: SessionManager, editor_scope: ElevableScope
    ) -> None:
        session = _RecordingSession(release=asyncio.Event())

        _, seen = await _PhasedUnitOfWork(
            manager, session, editor_scope
        ).cancelled_twice_while_clearing()

        assert seen == [ON]

    async def test_the_flag_is_cleared_once_it_ends(
        self, manager: SessionManager, editor_scope: ElevableScope
    ) -> None:
        session = _RecordingSession(release=asyncio.Event())

        await _PhasedUnitOfWork(manager, session, editor_scope).cancelled_twice_while_clearing()

        assert session.settings == [ON, CLEARED]


class TestAClearingThatFailsWhileCancelled:
    async def test_the_session_is_invalidated(
        self, manager: SessionManager, editor_scope: ElevableScope
    ) -> None:
        session = _RecordingSession(release=asyncio.Event(), fail_clearing=True)

        await _PhasedUnitOfWork(manager, session, editor_scope).cancelled_twice_while_clearing()

        assert session.invalidated == 1
