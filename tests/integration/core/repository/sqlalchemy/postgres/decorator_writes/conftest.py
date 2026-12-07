"""Compose one-slot PostgreSQL stores and the real inline job service."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager, nullcontext
from uuid import uuid4

import pytest
from sqlalchemy import MetaData, event
from sqlalchemy.schema import CreateSchema, DropSchema

from loom.core.cache import CacheConfig, CachedRepository
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.database import PoolConfig
from loom.core.stores.repository import CursorCodec
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.stores.sqlalchemy.schema import compile_all
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork, SQLAlchemyUnitOfWorkFactory
from loom.testing import make
from tests.helpers.jobs import JobKernel
from tests.helpers.persistence import open_session_manager_at
from tests.integration.core.repository.sqlalchemy.postgres._doubles import TracedResolver
from tests.unit.core.cache._doubles import CountingCacheStore

from ._doubles import (
    Budget,
    DispatchTrace,
    ObserveParcel,
    Parcel,
    Parcels,
    ParcelService,
    WriteProbe,
    Writes,
)


@pytest.fixture
async def writes(pg_admin_uri: str) -> AsyncIterator[Writes]:
    @asynccontextmanager
    async def open_store(uri: str, key: StoreKey) -> AsyncIterator[tuple[Parcels, WriteProbe]]:
        schema = f"decorator_writes_{uuid4().hex}"
        metadata = MetaData(schema=schema)
        compile_all(Parcel, metadata=metadata)
        manager = open_session_manager_at(
            uri,
            store=key,
            metadata=metadata,
            pool=make(PoolConfig, size=1, max_overflow=0, timeout=1, pre_ping=False),
        )
        try:
            async with manager.engine.begin() as conn:
                await conn.execute(CreateSchema(schema))
                await conn.run_sync(metadata.create_all)
            probe = WriteProbe()
            manager.session_factory.class_ = probe.instrument()
            engine = manager.engine.sync_engine
            event.listen(engine.pool, "checkout", probe.checkout)
            event.listen(engine.pool, "checkin", probe.checkin)
            event.listen(engine, "before_cursor_execute", probe.statements)
            event.listen(engine, "commit", probe.commits)
            yield Parcels(manager, Parcel, cursor_codec=CursorCodec.disabled()), probe
        finally:
            async with manager.engine.begin() as conn:
                await conn.execute(DropSchema(schema, cascade=True, if_exists=True))
            await manager.close()

    async with AsyncExitStack() as stack:
        main, probe = await stack.enter_async_context(open_store(pg_admin_uri, DEFAULT_STORE))
        audit, audit_probe = await stack.enter_async_context(
            open_store(os.environ.get("LOOM_PG_IT_URI_B", pg_admin_uri), StoreKey("audit"))
        )
        cache = CountingCacheStore()
        resolver = TracedResolver(cache, probe.trace)
        cached = CachedRepository(
            main, cache=cache, dependency_resolver=resolver, config=make(CacheConfig)
        )
        service = ParcelService(main, cached, probe)
        executor = UseCaseExecutor(
            UseCaseCompiler(),
            coordinator=OrderedCommits(
                {DEFAULT_STORE: SQLAlchemyUnitOfWorkFactory(main.session_manager)}
            ),
        )
        timer = DispatchTrace(probe)
        kernel = JobKernel()
        kernel.container.register_instance(Parcels, main)
        kernel.container.register_instance(TracedResolver, resolver)
        jobs = kernel.serve_inline(ObserveParcel, timer=timer)
        yield Writes(main, audit, service, executor, jobs, resolver, timer, audit_probe)


@pytest.fixture(params=[False, True], ids=["standalone", "held-in-writer"])
def reader_owner(
    writes: Writes, request: pytest.FixtureRequest
) -> tuple[AbstractAsyncContextManager[object], Budget]:
    if request.param:
        return SQLAlchemyUnitOfWork(writes.main.session_manager), (1, 0, 0)
    return nullcontext(), (0, 0, 0)
