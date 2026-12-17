"""The acting identity: one carrier; transports install it, work fixes it (spec 011, T09a)."""

from __future__ import annotations

import asyncio
import logging
import math
import time

import pytest

from loom.core.config import ConfigError
from loom.core.errors import DelegationExpired
from loom.core.execution import ExecutionScope
from loom.core.identity import ANONYMOUS, Delegation, Identity, IdentityContext, IdentityFixed
from loom.core.identity import context as identity_context
from loom.core.identity.context import IdentityEvent, IdentityKey
from loom.core.log_names import LogField
from loom.testing import make
from tests.helpers.delegation import acting_as, assert_new_delegation
from tests.helpers.loggers import CapturedLog, user_hash

_ALICE = make(Identity, subject="alice", mechanism="test")
_PROMOTED_ALICE = make(Identity, subject="alice", mechanism="test", roles=("admin",))
_BOB = make(Identity, subject="bob", mechanism="test")
_LATER = time.time() + 3600
_PASSED = time.time() - 1
_WORK = object()
"""Stands for the work fixing the identity: opaque to the identity layer."""


def _switched(events: list[tuple[str, dict[str, object]]]) -> list[tuple[object, object, object]]:
    subject_of = {user_hash(subject): subject for subject in (_ALICE.subject, _BOB.subject)}
    return [
        (
            subject_of.get(fields.get(IdentityKey.PREVIOUS_USER_HASH)),
            subject_of.get(fields.get(LogField.USER_HASH)),
            fields[LogField.USE_CASE],
        )
        for event, fields in events
        if event == IdentityEvent.CALLER_SWITCHED
    ]


class TestTheCarrier:
    def test_defaults_to_the_anonymous_identity_and_no_caller(self) -> None:
        assert IdentityContext.current().effective is ANONYMOUS
        assert IdentityContext.current().caller is None
        assert IdentityContext.current().delegation == (None, None)

    def test_installs_the_caller_with_the_deadline_it_resumes(self) -> None:
        with IdentityContext.as_transport_caller(_ALICE, until=_LATER):
            assert (IdentityContext.current().effective, IdentityContext.current().caller) == (
                _ALICE,
                _ALICE,
            )
            assert IdentityContext.current().delegation == Delegation(_ALICE, _LATER)

    def test_a_caller_with_no_deadline_starts_a_delegation_of_the_configured_window(
        self, window: float
    ) -> None:
        before = time.time()
        with IdentityContext.as_transport_caller(_ALICE):
            _, deadline = IdentityContext.current().delegation

        assert_new_delegation(deadline, before, window)

    @pytest.mark.parametrize("until", [10 * 3600.0, math.inf], ids=["far", "infinite"])
    def test_a_resumed_deadline_never_reaches_past_one_window(
        self, window: float, until: float
    ) -> None:
        """A tampered or skewed deadline is clamped to ``now + window``."""
        before = time.time()
        with acting_as(_ALICE, until=before + until):
            _, deadline = IdentityContext.current().delegation

        assert_new_delegation(deadline, before, window)

    def test_no_caller_has_no_deadline(self) -> None:
        with IdentityContext.as_transport_caller(None, until=_LATER):
            assert (IdentityContext.current().effective, IdentityContext.current().caller) == (
                ANONYMOUS,
                None,
            )
            assert IdentityContext.current().delegation == (None, None)

    def test_reset_restores_the_previous_identity(self) -> None:
        with IdentityContext.as_transport_caller(_ALICE):
            with IdentityContext.as_transport_caller(_BOB, until=_LATER):
                pass
            assert IdentityContext.current().effective is _ALICE

        assert IdentityContext.current().caller is None

    def test_restores_the_previous_context_when_transport_work_raises(self) -> None:
        with acting_as(_ALICE):
            previous = IdentityContext.current()
            with (
                pytest.raises(RuntimeError, match="transport failed"),
                IdentityContext.as_transport_caller(_BOB),
            ):
                raise RuntimeError("transport failed")
            assert IdentityContext.current() is previous

    async def test_concurrent_tasks_never_see_each_others_identity(self) -> None:
        """Two concurrent callers must not cross: the leak this design exists to prevent."""
        seen: dict[str, str] = {}

        async def _run(identity: Identity) -> None:
            with IdentityContext.as_transport_caller(identity):
                await asyncio.sleep(0)
                seen[identity.subject] = IdentityContext.current().effective.subject

        await asyncio.gather(_run(_ALICE), _run(_BOB))

        assert seen == {"alice": "alice", "bob": "bob"}


class TestATransportSwitch:
    """Outside work a transport may replace the caller; replacing a different one is logged."""

    def test_replacing_a_different_caller_is_logged(self, switches: CapturedLog) -> None:
        with (
            IdentityContext.as_transport_caller(_ALICE),
            IdentityContext.as_transport_caller(_BOB),
        ):
            pass

        assert _switched(switches.events) == [("alice", "bob", "transport")]

    @pytest.mark.parametrize(
        ("acting", "installed"),
        [(None, _ALICE), (_ALICE, _ALICE)],
        ids=["over-no-caller", "the-same-caller"],
    )
    def test_installing_over_no_caller_or_the_same_one_is_no_switch(
        self, switches: CapturedLog, acting: Identity | None, installed: Identity
    ) -> None:
        with (
            IdentityContext.as_transport_caller(acting),
            IdentityContext.as_transport_caller(installed),
        ):
            pass

        assert switches.events == []

    @pytest.mark.parametrize("error_type", [RuntimeError, StopIteration], ids=["runtime", "stop"])
    def test_a_failing_report_propagates_and_restores_the_caller(
        self, error_type: type[Exception]
    ) -> None:
        failure = error_type("logging failed")

        class AcmeBrokenHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                raise failure

        broken = AcmeBrokenHandler()
        log = logging.getLogger(identity_context.__name__)
        log.addHandler(broken)
        try:
            with acting_as(_ALICE):
                with (
                    pytest.raises(error_type, match="logging failed") as raised,
                    IdentityContext.as_transport_caller(_BOB),
                ):
                    pass
                assert raised.value is failure
                assert IdentityContext.current().caller is _ALICE
        finally:
            log.removeHandler(broken)


class TestAFixedIdentity:
    """Once work starts under an identity, only an explicit switch changes it."""

    def test_transport_scope_is_refused_naming_the_explicit_switch(self) -> None:
        with ExecutionScope(_ALICE):
            with (
                pytest.raises(IdentityFixed, match=r"executor\.run\(UseCase, identity=\.\.\.\)"),
                IdentityContext.as_transport_caller(_BOB),
            ):
                pass
            assert IdentityContext.current().caller is _ALICE

    def test_a_transport_sets_it_again_once_the_work_ended(self) -> None:
        with ExecutionScope(_ALICE):
            pass

        with IdentityContext.as_transport_caller(_BOB):
            assert IdentityContext.current().caller is _BOB


class TestPinnedFor:
    """``pinned_for(E, work, what)`` over the acting ``(C, D, work)`` when an execution opens."""

    @pytest.mark.parametrize(
        ("given", "logged"),
        [(_ALICE, []), (_PROMOTED_ALICE, [("alice", "alice", "AcmeUseCase")])],
        ids=["the-caller-acting", "the-same-subject-with-other-roles"],
    )
    def test_the_same_subject_keeps_the_deadline(
        self, switches: CapturedLog, given: Identity, logged: list[object]
    ) -> None:
        with acting_as(_ALICE, until=_LATER):
            pinned = IdentityContext.current().pinned_for(given, _WORK, "AcmeUseCase")

        assert (pinned.effective, pinned.caller, pinned.deadline, pinned.work) == (
            given,
            given,
            _LATER,
            _WORK,
        )
        assert _switched(switches.events) == logged

    @pytest.mark.parametrize("deadline", [_PASSED, math.nan], ids=["passed", "not-a-number"])
    @pytest.mark.parametrize(
        "given", [_ALICE, _PROMOTED_ALICE], ids=["the-caller-acting", "the-same-subject"]
    )
    def test_the_same_subject_past_its_deadline_is_refused(
        self, switches: CapturedLog, given: Identity, deadline: float
    ) -> None:
        with acting_as(_ALICE, until=deadline):
            acting = IdentityContext.current()
            with pytest.raises(DelegationExpired, match="system identity"):
                acting.pinned_for(given, _WORK, "AcmeUseCase")

        assert [event for event, _ in switches.events] == [IdentityEvent.DELEGATION_EXPIRED]

    def test_another_subject_is_a_logged_switch_with_a_new_delegation(
        self, switches: CapturedLog, window: float
    ) -> None:
        with acting_as(_ALICE, until=_PASSED):
            before = time.time()
            pinned = IdentityContext.current().pinned_for(_BOB, _WORK, "AcmeUseCase")

        assert pinned.caller is _BOB
        assert_new_delegation(pinned.deadline, before, window)
        assert _switched(switches.events) == [("alice", "bob", "AcmeUseCase")]

    def test_no_caller_given_under_one_is_a_logged_switch_with_no_deadline(
        self, switches: CapturedLog
    ) -> None:
        """Alice's deadline has passed: none is kept, so the work is not refused."""
        with acting_as(_ALICE, until=_PASSED):
            pinned = IdentityContext.current().pinned_for(None, _WORK, "AcmeUseCase")

        assert (pinned.effective, pinned.caller, pinned.deadline) == (ANONYMOUS, None, math.inf)
        pinned.refuse_expired()
        assert _switched(switches.events) == [("alice", None, "AcmeUseCase")]

    def test_a_caller_given_with_nothing_acting_is_the_transport_s_and_no_switch(
        self, switches: CapturedLog
    ) -> None:
        IdentityContext.current().pinned_for(_ALICE, _WORK, "AcmeUseCase")

        assert switches.events == []

    def test_a_caller_given_inside_work_with_none_is_a_switch_from_no_one(
        self, switches: CapturedLog
    ) -> None:
        outer = IdentityContext.current().pinned_for(None, _WORK, "AcmeOuter")

        outer.pinned_for(_ALICE, _WORK, "AcmeUseCase")

        assert _switched(switches.events) == [(None, "alice", "AcmeUseCase")]


@pytest.mark.usefixtures("window")
class TestDelegationLimit:
    def test_sets_the_window_a_request_s_delegation_lasts(self) -> None:
        before = time.time()
        IdentityContext.limit_delegation_to(42.0)

        with acting_as(_ALICE):
            assert_new_delegation(IdentityContext.current().delegation.until, before, 42.0)

    @pytest.mark.parametrize(
        "seconds",
        [math.inf, 1e400, math.nan, 0, -1.0],
        ids=["infinite", "overflowing", "nan", "zero", "negative"],
    )
    def test_refuses_anything_but_a_finite_number_above_zero(self, seconds: float) -> None:
        with pytest.raises(ConfigError, match="identity.max_delegation_seconds"):
            IdentityContext.limit_delegation_to(seconds)

        assert identity_context._max_delegation_seconds == 60.0  # pyright: ignore[reportPrivateUsage]

    def test_accepts_a_fraction_of_a_second(self) -> None:
        IdentityContext.limit_delegation_to(1.5)

        assert identity_context._max_delegation_seconds == 1.5  # pyright: ignore[reportPrivateUsage]


class TestDelegation:
    """What a dispatch captures: the authenticated caller and its deadline, a plain read."""

    @pytest.mark.parametrize("caller", [None, ANONYMOUS], ids=["no-caller", "anonymous"])
    def test_no_authenticated_caller_is_captured_as_no_caller(
        self, caller: Identity | None
    ) -> None:
        with acting_as(caller, until=_LATER):
            assert IdentityContext.current().delegation == Delegation(None, None)

    def test_an_authenticated_caller_is_captured_with_its_deadline(self) -> None:
        with acting_as(_ALICE, until=_LATER):
            assert IdentityContext.current().delegation == Delegation(_ALICE, _LATER)


class TestRefuseExpired:
    """The check of code acting for the caller outside an execution: RLS and audit."""

    @pytest.mark.parametrize(
        ("caller", "deadline"), [(None, None), (_ALICE, _LATER)], ids=["no-caller", "within"]
    )
    def test_passes_with_no_caller_and_within_the_deadline(
        self, caller: Identity | None, deadline: float | None
    ) -> None:
        with acting_as(caller, until=deadline):
            IdentityContext.current().refuse_expired()

    @pytest.mark.parametrize("deadline", [_PASSED, math.nan], ids=["passed", "not-a-number"])
    def test_refuses_past_the_deadline_logging_the_guidance(
        self, switches: CapturedLog, deadline: float
    ) -> None:
        with acting_as(_ALICE, until=deadline):
            acting = IdentityContext.current()
            with pytest.raises(DelegationExpired, match="system identity"):
                acting.refuse_expired()

        assert switches.events == [(IdentityEvent.DELEGATION_EXPIRED, {})]
