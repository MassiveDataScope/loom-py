"""A decorated method's write ownership on one-slot PostgreSQL pools."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager, AbstractContextManager, nullcontext
from functools import partial

import pytest
from sqlalchemy.exc import PendingRollbackError

from loom.core.errors import StoresNotCommittedError, UndeclaredStoreWrite, UnitOfWorkInsideScope
from loom.core.job.context import flush_pending_dispatches
from loom.core.stores.uow.coordinator import Uncertain
from tests.helpers.outliving import outlive
from tests.integration.support.scope_doubles import BusinessError, Run

from ._doubles import LATE_LABEL, NEW_PARCEL, REJECTED, RETURNED, UNUSED, Body, Budget, Writes

pytestmark = pytest.mark.integration
WRITE_ONLY = (RETURNED, UNUSED)
COMMITTED_TRACE = ["INSERT", "COMMIT", "cache", "dispatch"]
ROLLED_BACK_TRACE = ["INSERT"]


class TestDecoratedWrite:
    @pytest.mark.parametrize(
        "owner",
        [Writes.decorated_owner, Writes.uow_owner, Writes.use_case_owner],
        ids=["decorator", "unit-of-work", "use-case"],
    )
    @pytest.mark.parametrize(
        ("operation", "expectation", "trace", "durable", "jobs"),
        [
            (
                Writes.reject,
                partial(pytest.raises, BusinessError, match=REJECTED),
                ROLLED_BACK_TRACE,
                0,
                0,
            ),
            (Writes.catch_rejection, nullcontext, COMMITTED_TRACE, 1, 1),
            (
                Writes.catch_failed_flush,
                partial(pytest.raises, PendingRollbackError),
                ["INSERT", "INSERT"],
                0,
                0,
            ),
            (
                Writes.poison_participant,
                partial(pytest.raises, BusinessError, match=REJECTED),
                ROLLED_BACK_TRACE,
                0,
                0,
            ),
        ],
        ids=["escape", "caught-application", "caught-flush", "poisoned"],
    )
    async def test_owner_settles_joined_write(
        self,
        writes: Writes,
        owner: Callable[[Writes, Body], Awaitable[None]],
        operation: Callable[[Writes], Awaitable[None]],
        expectation: Callable[[], AbstractContextManager[object]],
        trace: list[str],
        durable: int,
        jobs: int,
    ) -> None:
        before = await writes.fingerprint()
        with expectation():
            await owner(writes, partial(operation, writes))

        await flush_pending_dispatches()
        assert (
            writes.budget(),
            writes.probe.trace,
            await writes.main.count(),
            await writes.fingerprint() != before,
            writes.timer.pending,
        ) == (WRITE_ONLY, trace, durable, bool(durable), jobs)

    async def test_commit_precedes_invalidation_and_job_delivery(self, writes: Writes) -> None:
        before = await writes.fingerprint()

        await writes.decorated_owner(writes.create_and_queue)

        assert (writes.budget(), writes.probe.trace) == (WRITE_ONLY, COMMITTED_TRACE)
        committed = await writes.fingerprint()
        await writes.jobs.wait_until_idle()
        assert (writes.handle.wait(), committed != before, writes.probe.loans) == (
            ("packed", committed),
            True,
            0,
        )

    async def test_uncertain_commit_still_invalidates_without_dispatch(
        self, writes: Writes
    ) -> None:
        before = await writes.fingerprint()
        writes.probe.lose_ack = True

        with pytest.raises(StoresNotCommittedError) as lost:
            await writes.decorated_owner(writes.create_and_queue)

        await flush_pending_dispatches()
        assert (
            [type(outcome) for outcome in lost.value.outcome.stores],
            writes.budget(),
            writes.probe.trace,
            await writes.main.count(),
            await writes.fingerprint() != before,
            writes.timer.pending,
        ) == ([Uncertain], WRITE_ONLY, ["INSERT", "COMMIT", "ack_lost", "cache"], 1, True, 0)

    async def test_cached_read_sees_pending_update_in_the_writer(self, writes: Writes) -> None:
        await writes.service.cached.create(NEW_PARCEL)
        await writes.service.cached.get_by_id(1)
        before = writes.budget()

        row = await writes.main.cached_read_after_update(writes.service.cached)

        assert row is not None
        assert (row.label, writes.budget(), writes.probe.trace[-3:]) == (
            LATE_LABEL,
            ((before[0][0] + 1, before[0][1] + 1, 0), UNUSED),
            ["UPDATE", "COMMIT", "cache"],
        )


class TestDecoratedReadRefusal:
    async def test_dispatch_is_refused_only_during_the_read_after_the_use_case_ends(
        self, writes: Writes
    ) -> None:
        async def open_use_case(body: Body) -> None:
            await writes.executor.execute(Run(body), read_only=True)

        async def dispatch_after_execution() -> None:
            with pytest.raises(
                UndeclaredStoreWrite,
                match="^a job dispatch is refused: the enclosing execution is read-only$",
            ):
                await writes.audit.during_read(writes.queue)
            await flush_pending_dispatches()
            assert writes.timer.pending == 0

            await writes.queue()
            await flush_pending_dispatches()

        await (await outlive(open_use_case, dispatch_after_execution))

        assert writes.probe.trace == ["dispatch"]

    @pytest.mark.parametrize(
        ("refused_write", "error"),
        [
            ("super", UndeclaredStoreWrite),
            ("sibling", UndeclaredStoreWrite),
            ("other-store", UndeclaredStoreWrite),
            ("decorated", UndeclaredStoreWrite),
            ("transactional", UndeclaredStoreWrite),
            ("use-case", UndeclaredStoreWrite),
            ("dispatch", UndeclaredStoreWrite),
            ("unit-of-work", UnitOfWorkInsideScope),
            ("single-store", UnitOfWorkInsideScope),
        ],
        indirect=["refused_write"],
        ids=[
            "super",
            "sibling",
            "other-store",
            "decorated",
            "transactional",
            "use-case",
            "dispatch",
            "unit-of-work",
            "single-store",
        ],
    )
    async def test_refusal_precedes_write_io(
        self,
        writes: Writes,
        refused_write: Callable[[], Awaitable[None]],
        error: type[Exception],
        reader_boundary: tuple[AbstractAsyncContextManager[object], Budget],
    ) -> None:
        owner, read_owner_budget = reader_boundary
        async with owner:
            with pytest.raises(error):
                await refused_write()

        await flush_pending_dispatches()
        assert (
            writes.budget(),
            writes.probe.trace,
            writes.audit_probe.trace,
            await writes.main.count(),
            await writes.audit.count(),
            writes.timer.pending,
        ) == ((read_owner_budget, RETURNED), [], [], 0, 0, 0)


class TestTransactionalService:
    async def test_joining_service_defers_invalidation_without_running_its_hook(
        self, writes: Writes
    ) -> None:
        await writes.decorated_owner(writes.service.create_cached)

        assert (writes.budget(), writes.probe.trace, writes.service.hooks) == (
            WRITE_ONLY,
            ["INSERT", "COMMIT", "cache"],
            [],
        )

    async def test_owning_service_collects_the_decorated_write(self, writes: Writes) -> None:
        await writes.service.create_decorated()

        events = [
            [(event.entity, event.op, event.ids) for event in batch]
            for batch in writes.service.hooks
        ]
        assert (writes.budget(), writes.probe.trace, events) == (
            WRITE_ONLY,
            ["INSERT", "COMMIT", "hook", "tagged-cache"],
            [[("loom_it_decorator_orders", "create", (1,))]],
        )
