"""A step finishes whatever happens to the task awaiting it."""

from __future__ import annotations

import asyncio
import contextvars
import gc
from concurrent.futures import ThreadPoolExecutor

import pytest

from loom.core.concurrency import run_in_executor, run_to_completion
from loom.stores.mongo.uow import MongoUnitOfWork
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork

from .conftest import DriverCloseProbe

_LONG = 60.0
"""A timeout no step here reaches."""

_REQUEST: contextvars.ContextVar[str] = contextvars.ContextVar("request", default="")


class TestRunInExecutor:
    async def test_returns_what_the_call_returned(self) -> None:
        with ThreadPoolExecutor(max_workers=1) as executor:
            assert await run_in_executor(executor, str.upper, "ab") == "AB"

    async def test_the_caller_context_is_visible_inside_the_thread(self) -> None:
        seen: list[str] = []

        def call() -> None:
            seen.append(_REQUEST.get())

        _REQUEST.set("req-42")
        with ThreadPoolExecutor(max_workers=1) as executor:
            await run_in_executor(executor, call)

        assert seen == ["req-42"]


class TestRunStepResult:
    async def test_returns_what_the_step_returned(self) -> None:
        async def step() -> str:
            return "done"

        assert await run_to_completion(step(), timeout=_LONG) == "done"

    async def test_raises_what_the_step_raised(self) -> None:
        async def step() -> None:
            raise ValueError("boom")

        call = step()

        with pytest.raises(ValueError, match="boom"):
            await run_to_completion(call, timeout=_LONG)


class TestRunStepTimeout:
    async def test_a_step_outlasting_its_timeout_raises_timeout_error(self) -> None:
        """The step ends on its own a little later, so an unbounded run fails instead of hanging."""
        call = asyncio.sleep(0.5)

        with pytest.raises(TimeoutError):
            await run_to_completion(call, timeout=0.01)


class TestRunStepCancellation:
    async def test_waits_through_repeated_cancellations_and_raises_the_first(self) -> None:
        finished: list[bool] = []
        gate = asyncio.Event()

        async def step() -> None:
            await gate.wait()
            finished.append(True)

        caller = asyncio.create_task(run_to_completion(step(), timeout=_LONG))
        await asyncio.sleep(0)
        caller.cancel("first")
        await asyncio.sleep(0)
        caller.cancel("second")
        await asyncio.sleep(0)
        gate.set()

        with pytest.raises(asyncio.CancelledError) as raised:
            await caller

        assert finished == [True]
        assert raised.value.args == ("first",)

    async def test_a_step_that_ends_cancelled_still_raises_the_callers_cancellation(self) -> None:
        gate = asyncio.Event()

        async def step() -> None:
            await gate.wait()
            raise asyncio.CancelledError("step's own")

        caller = asyncio.create_task(run_to_completion(step(), timeout=_LONG))
        await asyncio.sleep(0)
        caller.cancel("caller's")
        await asyncio.sleep(0)
        gate.set()

        with pytest.raises(asyncio.CancelledError) as raised:
            await caller

        assert raised.value.args == ("caller's",)


class TestCancelledClose:
    async def test_a_cancelled_close_is_not_collected_before_it_ends(
        self,
        unit_of_work_with_close_probe: SQLAlchemyUnitOfWork | MongoUnitOfWork,
        driver_close_probe: DriverCloseProbe,
    ) -> None:
        await unit_of_work_with_close_probe.begin()
        close = asyncio.create_task(unit_of_work_with_close_probe.close())
        await driver_close_probe.started.wait()

        close.cancel("first")
        await asyncio.sleep(0)
        close.cancel("second")
        await asyncio.sleep(0)
        gc.collect()

        pending = not close.done()
        released = driver_close_probe.pending()
        assert released is not None, "the close was collected before it ended"
        released.set_result(True)
        with pytest.raises(asyncio.CancelledError, match="first"):
            await close

        assert (pending, driver_close_probe.finished, unit_of_work_with_close_probe.session) == (
            True,
            True,
            None,
        )


class TestCloseTimeout:
    async def test_a_unit_of_work_keeps_its_body_error_when_close_times_out(
        self,
        unit_of_work_with_close_probe: SQLAlchemyUnitOfWork | MongoUnitOfWork,
        driver_close_probe: DriverCloseProbe,
    ) -> None:
        async def fail() -> None:
            async with unit_of_work_with_close_probe:
                raise ValueError("body failed")

        task = asyncio.create_task(fail())
        await driver_close_probe.started.wait()
        released = driver_close_probe.pending()
        assert released is not None
        released.set_exception(TimeoutError())

        with pytest.raises(ValueError, match="body failed") as raised:
            await task

        assert raised.value.__notes__ == [
            "Closing the unit of work for store 'default' failed: TimeoutError()"
        ]

    async def test_a_session_keeps_its_body_error_when_close_times_out(
        self, observed_sql_manager: SessionManager, driver_close_probe: DriverCloseProbe
    ) -> None:
        async def fail() -> None:
            async with observed_sql_manager.session():
                raise ValueError("body failed")

        task = asyncio.create_task(fail())
        await driver_close_probe.started.wait()
        released = driver_close_probe.pending()
        assert released is not None
        released.set_exception(TimeoutError())

        with pytest.raises(ValueError, match="body failed") as raised:
            await task

        assert raised.value.__notes__ == ["Closing the SQLAlchemy session failed: TimeoutError()"]


class TestSqlAlchemyCloseBoundary:
    async def test_invalidation_and_close_share_the_same_cleanup_task(
        self, observed_sql_manager: SessionManager, driver_close_probe: DriverCloseProbe
    ) -> None:
        uow = SQLAlchemyUnitOfWork(observed_sql_manager)
        await uow.begin()
        assert uow.session is not None
        await uow.session.begin()

        close = asyncio.create_task(uow.close())
        await driver_close_probe.started.wait()
        released = driver_close_probe.pending()
        assert released is not None
        released.set_result(True)
        await close

        assert driver_close_probe.close_task == driver_close_probe.invalidate_task
