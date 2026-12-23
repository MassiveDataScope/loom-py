"""Celery: the job service builds inside the execution; callback tasks act as the dispatcher.

The callback tasks run eagerly on a real Celery application: a sync callback
in the task's thread, an async one in the coroutine the worker's async bridge
runs (here its eager fallback, ``asyncio.run``). The task runs under alice's
ambient identity, as an eager callback does inside the job that links it: the
link envelope's identity governs, never the worker's (D7 revised, T09a).
"""

from __future__ import annotations

import time
from dataclasses import replace
from typing import Any, cast

import pytest

from loom.celery.runner import _WorkerTasks
from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import DelegationExpired, Unauthenticated
from loom.core.identity import Delegation, Identity
from loom.core.job.callback import CallbackOutcome, DispatchableCallbacks
from loom.core.use_case.factory import UseCaseFactory
from loom.core.use_case.markers import Caller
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


FAILURE = {"exc_type": "LookupError", "exc_code": "acme"}


class CallbackDelivery:
    def __init__(self, tasks: _WorkerTasks) -> None:
        self.tasks = tasks

    def apply(
        self,
        callback: type[Any],
        outcome: CallbackOutcome = CallbackOutcome.SUCCESS,
        *,
        until: float | None = None,
        **details: str,
    ) -> Any:
        task = self.tasks.register_callback(callback, outcome)
        kwargs: dict[str, Any] = {"job_id": "acme-job", "context": {}, **details}
        if until is not None:
            kwargs["identity"] = Delegation(BOB, until).encoded()
        args = ("acme-result",) if outcome is CallbackOutcome.SUCCESS else ()
        return task.apply(args=args, kwargs=kwargs)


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
        self, worker_tasks: _WorkerTasks, bridged: bool
    ) -> None:
        runtime = worker_tasks.bridge
        if bridged:
            runtime.initialize()
        try:
            task = worker_tasks.register_job(AcmeProbeJob)
            result = task.apply(
                kwargs={"identity": Delegation(BOB, time.time() + AN_HOUR).encoded()}
            )
            job = result.get()
        finally:
            runtime.shutdown()

        assert job.session.caller == BOB
        assert job.session.execution is job.ran_in

    async def test_a_dispatch_and_its_success_link_carry_the_caller_and_its_deadline(
        self, factory: UseCaseFactory, executor: UseCaseExecutor, window: float
    ) -> None:
        broker = CeleryBroker([AcmeProbeJob.__input_queue__])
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
        worker_tasks: _WorkerTasks,
        callback_log: CallbackLog,
        callback: type[AcmeCallback],
    ) -> None:
        CallbackDelivery(worker_tasks).apply(callback, until=time.time() + AN_HOUR).get()

        assert [seen.caller for _, seen in callback_log] == [BOB, BOB]
        assert callback_log[1][0] == "on_success"

    @CALLBACKS
    def test_a_failure_callback_acts_as_the_identity_its_link_carries(
        self,
        worker_tasks: _WorkerTasks,
        callback_log: CallbackLog,
        callback: type[AcmeCallback],
    ) -> None:
        CallbackDelivery(worker_tasks).apply(
            callback, CallbackOutcome.FAILURE, until=time.time() + AN_HOUR, **FAILURE
        ).get()

        assert [seen.caller for _, seen in callback_log] == [BOB, BOB]
        assert callback_log[1][0] == "on_failure"

    @CALLBACKS
    def test_a_link_without_an_identity_acts_as_no_one_not_as_the_worker(
        self,
        worker_tasks: _WorkerTasks,
        callback_log: CallbackLog,
        callback: type[AcmeCallback],
    ) -> None:
        """A link minted before the contract carried the caller fails closed."""
        CallbackDelivery(worker_tasks).apply(callback).get()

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
        CallbackDelivery(worker_tasks).apply(
            AcmeSuccessOnlyCallback, outcome, until=time.time() + AN_HOUR, **FAILURE
        ).get()

        assert [moment for moment, _ in callback_log] == moments

    def test_a_constructor_caller_receives_the_dispatcher(
        self, worker_tasks: _WorkerTasks, callback_log: CallbackLog
    ) -> None:
        CallbackDelivery(worker_tasks).apply(AcmeCallerCallback, until=time.time() + AN_HOUR).get()

        [(_, seen)] = callback_log
        assert seen.caller is not None
        assert seen.caller.subject == BOB.subject

    def test_a_constructor_caller_is_refused_when_the_link_carries_none(
        self, worker_tasks: _WorkerTasks
    ) -> None:
        result = CallbackDelivery(worker_tasks).apply(AcmeCallerCallback)

        with pytest.raises(Unauthenticated, match="identity="):
            result.get()

    def test_a_link_past_its_delegation_deadline_is_refused(
        self, worker_tasks: _WorkerTasks, callback_log: CallbackLog
    ) -> None:
        result = CallbackDelivery(worker_tasks).apply(AcmeCallback, until=time.time() - 1)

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
        result = CallbackDelivery(worker_tasks).apply(
            callback, CallbackOutcome.FAILURE, until=time.time() - 1, **FAILURE
        )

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
        "outcome", [CallbackOutcome.SUCCESS, CallbackOutcome.FAILURE], ids=["success", "failure"]
    )
    def test_its_constructor_caller_and_handle_see_the_link_caller(
        self,
        callback_log: CallbackLog,
        bridged_tasks: _WorkerTasks,
        outcome: CallbackOutcome,
    ) -> None:
        CallbackDelivery(bridged_tasks).apply(
            AcmeAsyncCallerCallback, outcome, until=time.time() + AN_HOUR, **FAILURE
        ).get()

        [(_, built), (hook, called)] = callback_log
        assert built.caller == BOB
        assert hook == f"on_{outcome}"
        assert (called.caller, called.handle) == (BOB, BOB.subject)

    def test_a_link_without_an_identity_fails_closed_on_the_bridge(
        self, callback_log: CallbackLog, bridged_tasks: _WorkerTasks
    ) -> None:
        CallbackDelivery(bridged_tasks).apply(AcmeAsyncCallback).get()

        assert callback_log == [("built", NO_CALLER), ("on_success", NO_CALLER)]
