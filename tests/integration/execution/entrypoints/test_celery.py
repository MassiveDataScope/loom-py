"""Celery: the job service builds inside the execution; callback tasks act as the dispatcher.

The callback tasks run eagerly on a real Celery application: a sync callback
in the task's thread, an async one in the coroutine the worker's async bridge
runs (here its eager fallback, ``asyncio.run``). The task runs under alice's
ambient identity, as an eager callback does inside the job that links it: the
link envelope's identity governs, never the worker's (D7 revised, T09a).
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import replace
from typing import Any, cast

import pytest
from celery import Celery  # type: ignore[import-untyped]

from loom.celery.runner import _CeleryProcessBridge, _WorkerTasks
from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import DelegationExpired, Unauthenticated
from loom.core.identity import Delegation, Identity
from loom.core.job.callback import CallbackOutcome, DispatchableCallbacks
from loom.core.job.config import JobSettings
from loom.core.job.envelope import JobEnvelope
from loom.core.use_case.factory import UseCaseFactory
from loom.core.use_case.markers import Caller
from loom.testing import make
from tests.helpers.celery import CeleryBroker
from tests.helpers.delegation import acting_as, assert_new_delegation
from tests.helpers.jobs import CeleryServiceFixture

from .doubles import (
    BOB,
    CALLBACKS,
    NO_CALLER,
    AcmeAsyncCallback,
    AcmeCallback,
    AcmeCallerCallback,
    AcmeProbeJob,
    AcmeRun,
    AcmeSuccessOnlyCallback,
    CallbackLog,
    Seen,
)

AN_HOUR = 3600.0


def link_from(identity: Identity, *, until: float) -> dict[str, Any]:
    """The caller part of a link envelope a dispatch acting as *identity* builds."""
    return {"identity": Delegation(identity, until).encoded()}


FAILURE = {"exc_type": "LookupError", "exc_code": "acme"}
"""What a worker sends the failure callback task when a job task ends with an error."""


class TestCeleryJobTransport:
    async def test_run_builds_inside_an_execution_as_the_caller_acting(
        self, factory: UseCaseFactory, executor: UseCaseExecutor
    ) -> None:
        service = CeleryServiceFixture(cast(Any, None), factory=factory, executor=executor)

        with acting_as(BOB, until=time.time() + AN_HOUR):
            job = await service.run(AcmeProbeJob)

        assert job.session.caller is BOB
        assert job.session.execution is job.ran_in

    async def test_run_with_nothing_acting_has_no_caller(
        self, factory: UseCaseFactory, executor: UseCaseExecutor
    ) -> None:
        service = CeleryServiceFixture(cast(Any, None), factory=factory, executor=executor)

        with pytest.raises(Unauthenticated):
            await service.run(AcmeProbeJob)


class TestCeleryJobTask:
    """The worker task resumes the envelope's caller once, eagerly and through the bridge."""

    @pytest.mark.parametrize("bridged", [False, True], ids=["eager", "bridge"])
    def test_acts_as_the_envelope_caller_within_its_delegation(
        self,
        celery_app: Celery,
        factory: UseCaseFactory,
        executor: UseCaseExecutor,
        bridged: bool,
    ) -> None:
        runtime = make(_CeleryProcessBridge)
        if bridged:
            runtime.initialize()
        try:
            make(
                _WorkerTasks,
                celery_app=celery_app,
                factory=factory,
                executor=executor,
                bridge=runtime,
                settings=make(JobSettings),
            ).register_job(AcmeProbeJob)
            task = celery_app.tasks[JobEnvelope.wire_name_for(AcmeProbeJob)]
            result = task.apply(kwargs=link_from(BOB, until=time.time() + AN_HOUR))
            job = result.get()
        finally:
            runtime.shutdown()

        assert job.session.caller == BOB
        assert job.session.execution is job.ran_in

    async def test_a_dispatch_and_its_success_link_carry_the_caller_and_its_deadline(
        self, factory: UseCaseFactory, executor: UseCaseExecutor, window: float
    ) -> None:
        broker = CeleryBroker([AcmeProbeJob.__queue__])
        service = CeleryServiceFixture(
            broker.app,
            factory=factory,
            executor=executor,
            callbacks=DispatchableCallbacks([AcmeCallback]),
        )

        async def dispatch() -> None:
            service.dispatch_after_commit(
                AcmeProbeJob, on_success=AcmeCallback, on_failure=AcmeCallback
            )

        before = time.time()
        await executor.execute(AcmeRun(dispatch), identity=BOB)

        (message,) = broker.sent()
        sent = message.kwargs["identity"]
        links = [link["kwargs"]["identity"] for link in message.callbacks]
        assert_new_delegation(sent["until"], before, window)
        assert sent == Delegation(BOB, sent["until"]).encoded()
        assert links == [sent]


@pytest.mark.usefixtures("as_alice")
class TestCeleryCallbackTasks:
    @CALLBACKS
    def test_a_success_callback_acts_as_the_identity_its_link_carries(
        self,
        succeed: Callable[..., Any],
        callback_log: CallbackLog,
        callback: type[AcmeCallback],
    ) -> None:
        succeed(callback, **link_from(BOB, until=time.time() + AN_HOUR)).get()

        assert [seen.caller for _, seen in callback_log] == [BOB, BOB]
        assert callback_log[1][0] == "on_success"

    @CALLBACKS
    def test_a_failure_callback_acts_as_the_identity_its_link_carries(
        self,
        worker_tasks: _WorkerTasks,
        callback_log: CallbackLog,
        callback: type[AcmeCallback],
    ) -> None:
        task = worker_tasks.register_callback(callback, CallbackOutcome.FAILURE)
        link = link_from(BOB, until=time.time() + AN_HOUR)

        task.apply(kwargs={"job_id": "acme-job", "context": {}, **FAILURE, **link}).get()

        assert [seen.caller for _, seen in callback_log] == [BOB, BOB]
        assert callback_log[1][0] == "on_failure"

    @CALLBACKS
    def test_a_link_without_an_identity_acts_as_no_one_not_as_the_worker(
        self,
        succeed: Callable[..., Any],
        callback_log: CallbackLog,
        callback: type[AcmeCallback],
    ) -> None:
        """A link minted before the contract carried the caller fails closed."""
        succeed(callback).get()

        assert callback_log == [("built", NO_CALLER), ("on_success", NO_CALLER)]

    @pytest.mark.parametrize(
        ("outcome", "moments"),
        [
            (CallbackOutcome.SUCCESS, ["built", "on_success"]),
            (CallbackOutcome.FAILURE, ["built"]),
        ],
        ids=["success-runs-the-override", "failure-runs-the-base-no-op"],
    )
    def test_a_callback_overriding_one_hook_serves_both_outcomes(
        self,
        worker_tasks: _WorkerTasks,
        callback_log: CallbackLog,
        outcome: CallbackOutcome,
        moments: list[str],
    ) -> None:
        task = worker_tasks.register_callback(AcmeSuccessOnlyCallback, outcome)
        link = {
            "job_id": "acme-job",
            "context": {},
            **FAILURE,
            **link_from(BOB, until=time.time() + AN_HOUR),
        }

        task.apply(
            args=("acme-result",) if outcome is CallbackOutcome.SUCCESS else (), kwargs=link
        ).get()

        assert [moment for moment, _ in callback_log] == moments

    def test_a_constructor_caller_receives_the_dispatcher(
        self, succeed: Callable[..., Any], callback_log: CallbackLog
    ) -> None:
        succeed(AcmeCallerCallback, **link_from(BOB, until=time.time() + AN_HOUR)).get()

        [(_, seen)] = callback_log
        assert seen.caller is not None
        assert seen.caller.subject == BOB.subject

    def test_a_constructor_caller_is_refused_when_the_link_carries_none(
        self, succeed: Callable[..., Any]
    ) -> None:
        result = succeed(AcmeCallerCallback)

        with pytest.raises(Unauthenticated, match="identity="):
            result.get()

    def test_a_link_past_its_delegation_deadline_is_refused(
        self, succeed: Callable[..., Any], callback_log: CallbackLog
    ) -> None:
        result = succeed(AcmeCallback, **link_from(BOB, until=time.time() - 1))

        with pytest.raises(Unauthenticated, match="system identity"):
            result.get()
        assert callback_log == []


class TestFailureCallbackDeadline:
    """A failure link past its deadline is refused before its hook runs."""

    @CALLBACKS
    def test_a_link_past_its_deadline_runs_no_hook(
        self,
        worker_tasks: _WorkerTasks,
        callback_log: CallbackLog,
        callback: type[AcmeCallback],
    ) -> None:
        task = worker_tasks.register_callback(callback, CallbackOutcome.FAILURE)
        link = link_from(BOB, until=time.time() - 1)
        result = task.apply(kwargs={"job_id": "acme-job", "context": {}, **FAILURE, **link})

        with pytest.raises(DelegationExpired):
            result.get()

        assert callback_log == []


class AcmeAsyncCallerCallback:
    """An async job callback whose constructor declares ``Caller()``."""

    def __init__(self, log: CallbackLog, caller: Identity = Caller()) -> None:
        log.append(("caller", replace(Seen.now(), caller=caller)))
        self.log = log

    async def on_success(self, job_id: str, result: Any, **context: Any) -> None:
        self.log.append(("on_success", Seen.now()))

    async def on_failure(
        self, job_id: str, exc_type: str, exc_code: str | None, **context: Any
    ) -> None:
        self.log.append(("on_failure", Seen.now()))


@pytest.mark.usefixtures("as_alice")
class TestAsyncCallbackThroughTheBridge:
    """An async callback runs on the bridge's loop, still as the identity its link carries."""

    @pytest.mark.parametrize(
        ("outcome", "job_result"),
        [(CallbackOutcome.SUCCESS, ("acme-result",)), (CallbackOutcome.FAILURE, ())],
        ids=["success", "failure"],
    )
    def test_its_constructor_caller_and_handle_see_the_link_caller(
        self,
        callback_log: CallbackLog,
        bridged_tasks: _WorkerTasks,
        outcome: CallbackOutcome,
        job_result: tuple[Any, ...],
    ) -> None:
        task = bridged_tasks.register_callback(AcmeAsyncCallerCallback, outcome)
        link = {
            "job_id": "acme-job",
            "context": {},
            **FAILURE,
            **link_from(BOB, until=time.time() + AN_HOUR),
        }

        task.apply(args=job_result, kwargs=link).get()

        [(_, built), (hook, called)] = callback_log
        assert built.caller == BOB
        assert hook == f"on_{outcome}"
        assert (called.caller, called.handle) == (BOB, BOB.subject)

    def test_a_link_without_an_identity_fails_closed_on_the_bridge(
        self, callback_log: CallbackLog, bridged_tasks: _WorkerTasks
    ) -> None:
        task = bridged_tasks.register_callback(AcmeAsyncCallback, CallbackOutcome.SUCCESS)

        task.apply(args=("acme-result",), kwargs={"job_id": "acme-job", "context": {}}).get()

        assert callback_log == [("built", NO_CALLER), ("on_success", NO_CALLER)]
