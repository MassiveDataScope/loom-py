"""Repositories, job transport recorder, and owner boundaries for the PostgreSQL contract."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.cache import CachedRepository
from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import Conflict
from loom.core.job import Job, JobHandle, JobService
from loom.core.job.policy import Countdown
from loom.core.job.timer import Step
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.uow.alone import single_store
from loom.core.stores.uow.scope import current_scope
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository, with_session_scope
from loom.stores.sqlalchemy.transactional import transactional
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import ManualTimer
from tests.integration.core.repository.sqlalchemy.postgres._doubles import (
    SessionProbe,
    TracedResolver,
)
from tests.integration.support.scope_doubles import BusinessError, Run

Body = Callable[[], Awaitable[None]]
Budget = tuple[int, int, int]

NEW_PARCEL = {"id": 1, "label": "packed"}
LATE_LABEL = "shipped"
REJECTED = "The shipment was rejected"


class Parcel(BaseModel):
    __tablename__ = "parcels"

    id: int = ColumnField(primary_key=True)
    label: str = ColumnField()


class WriteProbe(SessionProbe):
    def __init__(self) -> None:
        super().__init__()
        self.trace: list[str] = []
        self.lose_ack = False

    def commits(self, connection: object) -> None:
        self.trace.append("COMMIT")

    def statements(self, connection: object, cursor: object, statement: str, *args: Any) -> None:
        verb = statement.split()[0].upper()
        if verb in {"INSERT", "UPDATE", "DELETE"}:
            self.trace.append(verb)

    def instrument(self) -> type[AsyncSession]:
        observed = super().instrument()
        probe = self

        class SessionWithAckFault(observed):  # type: ignore[valid-type, misc]
            async def commit(self) -> None:
                await super().commit()
                if probe.lose_ack:
                    probe.trace.append("ack_lost")
                    raise OSError("Commit acknowledgement lost")

        return SessionWithAckFault


class Parcels(SQLAlchemyRepository[Parcel, int]):
    @with_session_scope(write=True)
    async def write_in_scope(self, session: AsyncSession, body: Body) -> None:
        await body()

    @with_session_scope(write=False)
    async def read_in_scope(self, session: AsyncSession, body: Body) -> None:
        await session.execute(text("SELECT 1"))
        await body()

    @with_session_scope(write=False)
    async def try_super_create(self, session: AsyncSession) -> None:
        await session.execute(text("SELECT 1"))
        await super().create(NEW_PARCEL)

    @with_session_scope(write=True)
    async def create_parcel(self, session: AsyncSession) -> None:
        await super().create(NEW_PARCEL)

    @with_session_scope(write=True)
    async def fail_flush(self, session: AsyncSession) -> None:
        session.add(self.create_object(NEW_PARCEL))
        await session.flush()

    @with_session_scope(write=True)
    async def cached_read_after_update(
        self, session: AsyncSession, cached: CachedRepository[Parcel, Any, Any, int]
    ) -> Parcel | None:
        await session.execute(text("SELECT 1"))
        await cached.update(1, {"label": LATE_LABEL})
        return await cached.get_by_id(1)


class ObserveParcel(Job[tuple[str, str]]):
    def __init__(self, repository: Parcels, resolver: TracedResolver) -> None:
        self.repository = repository
        self.resolver = resolver

    async def execute(self, row_id: int) -> tuple[str, str]:
        row = await self.repository.get_by_id(row_id)
        assert row is not None
        tags = self.resolver.entity_tags(self.repository.entity_name, row_id)
        return row.label, await self.resolver.fingerprint(tags)


class DispatchTrace(ManualTimer):
    def __init__(self, probe: WriteProbe) -> None:
        super().__init__()
        self.probe = probe

    def schedule(self, delay: Countdown, step: Step, *, job: str, task_id: str) -> None:
        assert self.probe.loans == 0
        self.probe.trace.append("dispatch")
        super().schedule(delay, step, job=job, task_id=task_id)


class ParcelService:
    def __init__(
        self,
        repository: Parcels,
        cached: CachedRepository[Parcel, Any, Any, int],
        probe: WriteProbe,
    ) -> None:
        self.repository = repository
        self.session_manager = repository.session_manager
        self.cached = cached
        self.hooks: list[tuple[MutationEvent, ...]] = []
        self.probe = probe

    @transactional
    async def create_cached(self) -> None:
        scope = current_scope()
        assert scope is not None and scope.mutations is None
        await self.cached.create(NEW_PARCEL)

    @transactional
    async def create_decorated(self) -> None:
        await self.repository.create_parcel()
        scope = current_scope()
        assert scope is not None and scope.mutations is not None
        assert len(scope.mutations) == 1

    async def on_transaction_committed(self, events: tuple[MutationEvent, ...]) -> None:
        self.hooks.append(events)
        self.probe.trace.append("hook")


class Writes:
    def __init__(
        self,
        main: Parcels,
        audit: Parcels,
        service: ParcelService,
        executor: UseCaseExecutor,
        jobs: JobService,
        resolver: TracedResolver,
        timer: DispatchTrace,
        audit_probe: WriteProbe,
    ) -> None:
        self.main = main
        self.audit = audit
        self.service = service
        self.executor = executor
        self.jobs = jobs
        self.resolver = resolver
        self.timer = timer
        self.audit_probe = audit_probe
        self.probe = timer.probe
        self.handle: JobHandle[tuple[str, str]]
        self.sibling = Parcels(audit.session_manager, Parcel, cursor_codec=audit.cursor_codec)

    def budget(self) -> tuple[Budget, Budget]:
        return (
            (
                len(self.probe.sessions),
                self.probe.checkouts,
                self.main.session_manager.engine.pool.checkedout(),
            ),
            (
                len(self.audit_probe.sessions),
                self.audit_probe.checkouts,
                self.audit.session_manager.engine.pool.checkedout(),
            ),
        )

    async def fingerprint(self) -> str:
        tags = self.resolver.entity_tags(self.main.entity_name, 1)
        return await self.resolver.fingerprint(tags)

    async def queue(self) -> None:
        self.handle = self.jobs.dispatch_after_commit(ObserveParcel, params={"row_id": 1})

    async def create_and_queue(self) -> None:
        await self.service.cached.create(NEW_PARCEL)
        await self.queue()
        assert "dispatch" not in self.probe.trace

    async def reject(self) -> None:
        await self.main.write_in_scope(self.create_queue_and_reject)

    async def create_queue_and_reject(self) -> None:
        await self.create_and_queue()
        raise BusinessError(REJECTED)

    async def catch_rejection(self) -> None:
        with pytest.raises(BusinessError, match=REJECTED):
            await self.reject()

    async def catch_failed_flush(self) -> None:
        await self.main.write_in_scope(self.create_and_queue)
        with pytest.raises(Conflict):
            await self.main.fail_flush()

    async def poison_participant(self) -> None:
        await self.main.write_in_scope(self.create_and_queue)
        manager = self.main.session_manager
        scope = current_scope()
        assert scope is not None
        participant = scope.participant_for(manager.store, manager, write=False)
        assert participant is not None
        participant.poison(BusinessError(REJECTED))

    async def decorated_owner(self, body: Body) -> None:
        await self.main.write_in_scope(body)

    async def uow_owner(self, body: Body) -> None:
        async with SQLAlchemyUnitOfWork(self.main.session_manager):
            await body()

    async def use_case_owner(self, body: Body) -> None:
        await self.executor.execute(Run(body))

    async def sibling_create(self) -> None:
        await self.sibling.create(NEW_PARCEL)

    async def main_create(self) -> None:
        await self.main.create(NEW_PARCEL)

    async def write_use_case(self) -> None:
        await self.use_case_owner(self.main_create)

    async def enter_uow(self) -> None:
        await self.uow_owner(self.main_create)

    async def enter_single_store(self) -> None:
        manager = self.main.session_manager
        async with single_store(manager.store, SQLAlchemyUnitOfWork(manager)):
            await self.main_create()
