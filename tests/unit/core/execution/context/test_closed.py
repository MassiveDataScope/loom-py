"""Reading the identity fails closed, and every exit path closes the execution."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

import pytest

from loom.core.errors import DelegationExpired, Unauthenticated
from loom.core.execution import (
    ExecutionContext,
    ExecutionRequired,
    ExecutionScope,
    MarkerNotResolved,
    NoExecution,
)
from loom.core.identity import ANONYMOUS, Identity, IdentityContext, IdentityFixed
from loom.testing import make
from tests.helpers.delegation import acting_as
from tests.unit.core.execution.context.doubles import PlannedFailure

_ALICE = make(Identity, subject="acme-alice", mechanism="test")


class TestExecutionIdentity:
    """Reading the execution identity fails closed outside an execution."""

    def test_no_execution_raises_execution_required_even_with_an_ambient_identity(self) -> None:
        """D2: An execution identity requires an execution even with a transport caller."""
        with acting_as(_ALICE), pytest.raises(ExecutionRequired):
            ExecutionContext.identity()

    def test_the_anonymous_identity_is_carried_like_any_other(self) -> None:
        """Refusing ``ANONYMOUS`` is the consumer's rule, not the context's."""
        with ExecutionScope(ANONYMOUS):
            assert ExecutionContext.identity() is ANONYMOUS


class TestLiveExecutionIdentity:
    """The identity a tool or a handle acts as: the execution's, refused past its deadline."""

    def test_returns_the_identity_within_the_delegation(self, window: float) -> None:
        with ExecutionScope(_ALICE):
            assert ExecutionContext.live_identity() is _ALICE

    def test_refuses_a_live_execution_past_the_caller_s_deadline(
        self, past_the_window: Callable[[], None]
    ) -> None:
        with ExecutionScope(_ALICE):
            assert ExecutionContext.identity() is _ALICE
            past_the_window()

            assert ExecutionContext.identity() is _ALICE
            with pytest.raises(DelegationExpired):
                ExecutionContext.live_identity()

    def test_refuses_outside_an_execution_and_an_execution_with_no_caller(self) -> None:
        with acting_as(_ALICE), pytest.raises(ExecutionRequired):
            ExecutionContext.live_identity()
        with ExecutionScope(None), pytest.raises(Unauthenticated):
            ExecutionContext.live_identity()


class TestNoExecution:
    """Singletons are built here: no execution, and no caller, fixed."""

    def test_no_execution_hides_the_enclosing_execution_and_restores_it(self) -> None:
        """Singletons are built here: an identity read in a constructor fails closed."""
        with ExecutionScope(_ALICE):
            outer = ExecutionContext.find_current()
            with NoExecution():
                assert ExecutionContext.find_current() is None
                with pytest.raises(ExecutionRequired):
                    ExecutionContext.identity()
            assert ExecutionContext.find_current() is outer

    def test_no_execution_acts_as_no_one_and_restores_the_caller(self) -> None:
        """D2: a singleton built inside an execution reads ``ANONYMOUS``, never the caller."""
        with ExecutionScope(_ALICE):
            with NoExecution():
                assert IdentityContext.current().effective is ANONYMOUS
                assert IdentityContext.current().caller is None
                with (
                    pytest.raises(IdentityFixed),
                    IdentityContext.as_transport_caller(_ALICE),
                ):
                    pass
            assert IdentityContext.current().caller is _ALICE


class TestExitPaths:
    """Every exit path closes the execution."""

    def test_a_raising_body_closes_the_execution(self) -> None:
        with pytest.raises(PlannedFailure), ExecutionScope(_ALICE):
            raise PlannedFailure
        assert ExecutionContext.find_current() is None

        token = ExecutionContext.entered(_ALICE)
        with pytest.raises(PlannedFailure):
            try:
                raise PlannedFailure
            finally:
                token.close()
        assert ExecutionContext.find_current() is None

    async def test_a_cancelled_body_closes_the_execution(self) -> None:
        """Cancelled at an await inside the execution, from outside the task."""
        inside = asyncio.Event()
        seen_after: list[object] = []

        async def body() -> None:
            try:
                token = ExecutionContext.entered(_ALICE)
                try:
                    inside.set()
                    await asyncio.Event().wait()
                finally:
                    token.close()
            finally:
                seen_after.append(ExecutionContext.find_current())

        task = asyncio.create_task(body())
        await inside.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert seen_after == [None]
        assert ExecutionContext.find_current() is None
        assert IdentityContext.current().effective is ANONYMOUS


class TestMarkerNotResolved:
    def test_an_unresolved_marker_is_an_attribute_error(self) -> None:
        """S4; T07 owns the marker behaviour."""
        assert issubclass(MarkerNotResolved, AttributeError)
