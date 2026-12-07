"""PostgreSQL fixtures with one-slot pools and explicit session instrumentation."""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import AsyncExitStack
from functools import partial
from uuid import uuid4

import pytest
from sqlalchemy import MetaData, event, select
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.schema import CreateSchema, DropSchema

from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.database import PoolConfig
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.schema import compile_all
from loom.testing import make
from tests.helpers.persistence import open_session_manager_at

from ._doubles import ObservedStore, Order, Orders, RowLock, StoreProbe


@pytest.fixture
async def stores(
    pg_admin_uri: str, ephemeral_cursor_codec: CursorCodec, request: pytest.FixtureRequest
) -> AsyncIterator[tuple[ObservedStore, ObservedStore]]:
    schema = f"decorator_scope_{uuid4().hex}"
    metadata = MetaData(schema=schema)
    compile_all(Order, metadata=metadata)
    timeout = getattr(request, "param", 1)
    pool = make(PoolConfig, size=1, max_overflow=0, pre_ping=False, timeout=timeout)
    observed = []
    async with AsyncExitStack() as cleanup:
        for key in (DEFAULT_STORE, StoreKey("secondary")):
            manager = open_session_manager_at(
                pg_admin_uri, store=key, pool=pool, metadata=metadata, inject_trace_id=False
            )
            cleanup.push_async_callback(manager.close)
            probe = StoreProbe()
            manager.session_factory.class_ = probe.instrument()
            engine = manager.engine.sync_engine
            event.listen(engine, "checkout", probe.checkout)
            event.listen(engine, "checkin", probe.checkin)
            event.listen(engine, "before_cursor_execute", probe.statement)
            event.listen(engine, "commit", probe.commit)
            new_repository = partial(
                Orders, session_manager=manager, model=Order, cursor_codec=ephemeral_cursor_codec
            )
            observed.append(ObservedStore(new_repository(), new_repository(), probe))

        primary, secondary = observed
        admin = create_async_engine(pg_admin_uri, poolclass=NullPool)
        cleanup.push_async_callback(admin.dispose)
        async with admin.begin() as conn:
            await conn.execute(CreateSchema(schema))
            await conn.run_sync(metadata.create_all)
        try:
            yield primary, secondary
            assert primary.usage()[2] == secondary.usage()[2] == 0
        finally:
            async with admin.begin() as conn:
                await conn.execute(DropSchema(schema, cascade=True))


@pytest.fixture
async def row_lock(
    pg_admin_uri: str, stores: tuple[ObservedStore, ObservedStore]
) -> AsyncIterator[RowLock]:
    _, secondary = stores
    table = secondary.repository.table
    admin = create_async_engine(pg_admin_uri, poolclass=NullPool)
    try:
        async with admin.begin() as conn:
            await conn.execute(table.insert().values(id=1, label="locked"))
        async with admin.begin() as conn:
            await conn.execute(select(table.c.id).where(table.c.id == 1).with_for_update())
            yield RowLock(conn)
    finally:
        await admin.dispose()


@pytest.fixture
def close_timeout(stores: tuple[ObservedStore, ObservedStore]) -> Iterator[None]:
    _, secondary = stores
    factory = secondary.repository.session_manager.session_factory
    observed = factory.class_

    class TimesOutClosing(observed):
        async def close(self) -> None:
            await super().close()
            raise TimeoutError("driver timed out")

    factory.class_ = TimesOutClosing
    try:
        yield
    finally:
        factory.class_ = observed
