"""Acme shipping's job on the inline job service: dispatched, run and gathered as each caller.

No transport is mounted: the jobs run in process, on the inline job service
``app.job_service: inline`` composes. H1 on inline jobs, H7 over concurrent
runs, and the job a caller-less dispatch runs failing closed.
"""

from __future__ import annotations

import asyncio

import pytest

from loom.composition import Application
from loom.core.engine.observation import UseCaseEvent
from loom.core.errors import Unauthenticated
from loom.core.execution import ExecutionRequired
from loom.core.identity import Identity
from loom.core.job.handle import JobFailedError
from loom.core.log_names import LogField
from tests.helpers.loggers import CapturedLog
from tests.integration.hexagonal.adapters import ANA, BO
from tests.integration.hexagonal.conftest import (
    CALLERS,
    SECOND_SHIPMENT,
    SHIPMENT,
    Seen,
)
from tests.integration.hexagonal.shipping import ShipmentQueries, TrackShipmentJob


class TestTrackShipmentJobInline:
    @CALLERS
    async def test_runs_through_adapters_acting_as_the_dispatcher(
        self, application: Application, seen: Seen, caller: Identity
    ) -> None:
        async with application.running():
            handle = await SHIPMENT.dispatched_by(application, caller)

        assert handle.wait() == SHIPMENT.notice_for(caller)
        assert seen.calls == SHIPMENT.acted_as(caller)

    async def test_two_concurrent_runs_never_see_each_others_caller(
        self, application: Application, seen: Seen
    ) -> None:
        seen.rendezvous = asyncio.Barrier(2)

        async with application.running():
            ana, bo = await asyncio.gather(
                SHIPMENT.run_as(application, ANA), SECOND_SHIPMENT.run_as(application, BO)
            )

        assert (ana, bo) == (SHIPMENT.notice_for(ANA), SECOND_SHIPMENT.notice_for(BO))
        assert sorted(seen.calls, key=repr) == sorted(SHIPMENT.acted_as(ANA, BO), key=repr)


class TestACallerlessDispatch:
    async def test_fails_the_job_before_reaching_an_adapter(
        self, application: Application, seen: Seen, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with application.running():
            await SHIPMENT.dispatched_by(application, None)

        log = CapturedLog(caplog)
        (failure,) = [
            entry
            for _, entry in log.events
            if entry.get(LogField.USE_CASE) == TrackShipmentJob.__name__
            and entry.get(LogField.STATUS) == "failure"
        ]
        assert log.exception_types(UseCaseEvent.FAILED) == [Unauthenticated] * 2
        assert "error" not in failure
        assert seen.calls == []

    async def test_waits_into_job_failed_error(self, application: Application) -> None:
        async with application.running():
            handle = await SHIPMENT.dispatched_by(application, None)

        with pytest.raises(JobFailedError):
            handle.wait()


class TestAnAdapterOutsideAnExecution:
    async def test_fails_closed_when_used(self, application: Application, seen: Seen) -> None:
        async with application.running():
            queries = application.kernel.container.resolve(ShipmentQueries)
            with pytest.raises(ExecutionRequired):
                await queries.status_of("ACME-1")

        assert seen.calls == []
