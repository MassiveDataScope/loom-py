"""Compose and instrument one-slot PostgreSQL stores."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from functools import partial
from typing import Any, Protocol
from uuid import uuid4

import pytest
from sqlalchemy import MetaData, event, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.schema import CreateSchema, DropSchema

from loom.core.authz.product import clear_authz_product, register_authz_product
from loom.core.cache import CacheConfig, CachedRepository
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity, reset_identity, set_identity
from loom.core.model import BaseModel
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.database import PoolConfig
from loom.core.stores.elevation import ScopedElevationSink
from loom.core.stores.repository import CursorCodec
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.stores.sqlalchemy.rls import DeferredScopedSettings, SQLAlchemyStoreElevation
from loom.stores.sqlalchemy.rls.provider import install_pool_reset
from loom.stores.sqlalchemy.schema import compile_all, scoped_tables
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork, SQLAlchemyUnitOfWorkFactory
from loom.testing import make
from tests.helpers.jobs import JobKernel
from tests.helpers.persistence import open_session_manager_at
from tests.integration.rls.conftest import U1, NotesProduct
from tests.integration.rls.conftest import pg_admin_uri_b as pg_admin_uri_b
from tests.unit.core.cache._doubles import CountingCacheStore

from .._doubles import TracedResolver
from ._doubles import (
    AUDIT,
    ELEVATION_FLAG,
    ENTRY,
    UNUSED,
    UNUSED_CONNECTION,
    AuditEntries,
    AuditEntry,
    Budget,
    CacheReads,
    DecoratedProbe,
    DispatchTrace,
    Entries,
    Entry,
    EntryNote,
    ObservedStore,
    ObserveParcel,
    Order,
    Orders,
    Parcels,
    ParcelService,
    ReadCache,
    RestrictedNote,
    RestrictedNotes,
    RowLock,
    Writes,
)


class OpenStore(Protocol):
    def __call__(
        self, uri: str, store: StoreKey, metadata: MetaData, *, timeout: float = 1, **settings: Any
    ) -> AbstractAsyncContextManager[tuple[SessionManager, DecoratedProbe]]: ...


@pytest.fixture
def observed_store() -> OpenStore:
    @asynccontextmanager
    async def open_store(
        uri: str, store: StoreKey, metadata: MetaData, *, timeout: float = 1, **settings: Any
    ) -> AsyncIterator[tuple[SessionManager, DecoratedProbe]]:
        manager = open_session_manager_at(
            uri,
            store=store,
            metadata=metadata,
            pool=make(PoolConfig, size=1, max_overflow=0, timeout=timeout, pre_ping=False),
            inject_trace_id=False,
            **settings,
        )
        probe = DecoratedProbe()
        manager.session_factory.class_ = probe.instrument()
        engine = manager.engine.sync_engine
        event.listen(engine.pool, "checkout", probe.checkout)
        event.listen(engine.pool, "checkin", probe.checkin)
        event.listen(engine, "before_cursor_execute", probe.statement)
        event.listen(engine, "commit", probe.commit)
        try:
            yield manager, probe
        finally:
            assert manager.engine.pool.checkedout() == 0
            await manager.close()

    return open_store


class StoreSchema(Protocol):
    def __call__(
        self, uri: str, store: StoreKey, *models: type[BaseModel]
    ) -> AbstractAsyncContextManager[MetaData]: ...


@pytest.fixture
def store_schema() -> StoreSchema:
    @asynccontextmanager
    async def create_schema(
        uri: str, store: StoreKey, *models: type[BaseModel]
    ) -> AsyncIterator[MetaData]:
        metadata = MetaData(schema=f"decorator_{uuid4().hex}")
        compile_all(*models, metadata=metadata, store=store)
        admin = create_async_engine(uri, poolclass=NullPool)
        try:
            async with admin.begin() as conn:
                await conn.execute(CreateSchema(metadata.schema))
                await conn.run_sync(metadata.create_all)
            try:
                yield metadata
            finally:
                async with admin.begin() as conn:
                    await conn.execute(DropSchema(metadata.schema, cascade=True))
        finally:
            await admin.dispose()

    return create_schema


@pytest.fixture
async def entries(
    pg_admin_uri: str, store_schema: StoreSchema, observed_store: OpenStore
) -> AsyncIterator[tuple[Entries, DecoratedProbe]]:
    async with (
        store_schema(pg_admin_uri, DEFAULT_STORE, Entry, EntryNote) as metadata,
        observed_store(pg_admin_uri, DEFAULT_STORE, metadata) as (manager, probe),
    ):
        yield Entries(manager, Entry, cursor_codec=CursorCodec.disabled()), probe


@pytest.fixture
async def cache_reads(
    request: pytest.FixtureRequest,
    pg_admin_uri_b: str,
    entries: tuple[Entries, DecoratedProbe],
    store_schema: StoreSchema,
    observed_store: OpenStore,
) -> AsyncIterator[CacheReads]:
    a, probe_a = entries
    cls = getattr(request, "param", AuditEntries)
    cache = ReadCache()
    async with (
        store_schema(pg_admin_uri_b, AUDIT, AuditEntry) as metadata,
        observed_store(pg_admin_uri_b, AUDIT, metadata) as (manager, probe_b),
    ):
        b = cls(manager, AuditEntry, cursor_codec=CursorCodec.disabled(), entries=a)
        trace: list[str] = []
        cached_b = CachedRepository(
            b,
            config=make(CacheConfig, enabled=True, ttl_jitter=0.0),
            cache=cache,
            dependency_resolver=TracedResolver(CountingCacheStore(), trace),
        )
        reads = CacheReads(
            a, b, cached_b, cache, probe_a, probe_b, UseCaseExecutor(UseCaseCompiler()), trace
        )
        for repository in (a, b):
            event.listen(
                repository.session_manager.engine.sync_engine, "commit", reads.record_commit
            )
        yield reads


@pytest.fixture
async def cache_prepared(request: pytest.FixtureRequest, cache_reads: CacheReads) -> CacheReads:
    if request.param:
        assert await cache_reads.query("query") == 1
    return cache_reads


@pytest.fixture
async def seeded_cache_reads(cache_reads: CacheReads) -> CacheReads:
    await cache_reads.b.create(ENTRY)
    cache_reads.trace.clear()
    return cache_reads


@pytest.fixture
async def projected_entry(
    entries: tuple[Entries, DecoratedProbe], state: str
) -> tuple[Entries, DecoratedProbe]:
    repo, _ = entries
    await repo.create(ENTRY)
    if state == "default-projection":
        schema = repo.session_manager.metadata.schema
        async with repo.session_manager.engine.begin() as conn:
            await conn.execute(
                text(f"INSERT INTO {schema}.{EntryNote.__tablename__} VALUES (1, :entry)"),
                {"entry": ENTRY["id"]},
            )
    return entries


@pytest.fixture
def notes_identity() -> Iterator[None]:
    register_authz_product(make(NotesProduct))
    token = set_identity(make(Identity, subject=U1))
    try:
        yield
    finally:
        reset_identity(token)
        clear_authz_product()


@pytest.fixture
async def restricted_notes(
    pg_admin_uri_b: str, store_schema: StoreSchema, observed_store: OpenStore
) -> AsyncIterator[tuple[RestrictedNotes, DecoratedProbe, str, ScopedElevationSink]]:
    async with store_schema(pg_admin_uri_b, AUDIT, RestrictedNote) as metadata:
        role = f"reader_{uuid4().hex}"
        password = uuid4().hex
        table = f"{metadata.schema}.{RestrictedNote.__tablename__}"
        admin = create_async_engine(pg_admin_uri_b, poolclass=NullPool)
        try:
            async with admin.begin() as conn:
                for sql in (
                    f"CREATE ROLE {role} LOGIN NOBYPASSRLS PASSWORD '{password}'",
                    f"GRANT USAGE ON SCHEMA {metadata.schema} TO {role}",
                    f"GRANT SELECT ON {table} TO {role}",
                    f"INSERT INTO {table} VALUES ('{U1}', 1, '{U1}'), ('{U1}', 2, 'other')",
                    f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY",
                    f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY",
                    f"CREATE POLICY visible_notes ON {table} USING ("
                    "editor = current_setting('loom.scope.editor', true) OR "
                    f"current_setting('{ELEVATION_FLAG}', true) = 'on')",
                ):
                    await conn.execute(text(sql))
            url = make_url(pg_admin_uri_b).set(username=role, password=password)
            provider = DeferredScopedSettings(
                {"editor": "identity.subject", "owner": "identity.subject"}, path="decorator"
            )
            provider.attach(scoped_tables(metadata))
            async with observed_store(
                url.render_as_string(hide_password=False),
                AUDIT,
                metadata,
                session_settings=provider,
            ) as (manager, probe):
                install_pool_reset(manager.engine)
                repository = RestrictedNotes(
                    manager, RestrictedNote, cursor_codec=CursorCodec.disabled()
                )
                sink = ScopedElevationSink({AUDIT: SQLAlchemyStoreElevation(manager)})
                yield repository, probe, role, sink
        finally:
            async with admin.begin() as conn:
                await conn.execute(text(f"DROP OWNED BY {role}"))
                await conn.execute(text(f"DROP ROLE {role}"))
            await admin.dispose()


@pytest.fixture
async def stores(
    pg_admin_uri: str,
    ephemeral_cursor_codec: CursorCodec,
    request: pytest.FixtureRequest,
    store_schema: StoreSchema,
    observed_store: OpenStore,
) -> AsyncIterator[tuple[ObservedStore, ObservedStore]]:
    secondary_key = StoreKey("secondary")
    timeout = getattr(request, "param", 1)
    async with (
        store_schema(pg_admin_uri, DEFAULT_STORE, Order) as metadata,
        observed_store(pg_admin_uri, DEFAULT_STORE, metadata, timeout=timeout) as primary,
        observed_store(pg_admin_uri, secondary_key, metadata, timeout=timeout) as secondary,
    ):
        main, main_probe = primary
        other, other_probe = secondary
        yield (
            ObservedStore(
                Orders(main, Order, cursor_codec=ephemeral_cursor_codec),
                Orders(main, Order, cursor_codec=ephemeral_cursor_codec),
                main_probe,
            ),
            ObservedStore(
                Orders(other, Order, cursor_codec=ephemeral_cursor_codec),
                Orders(other, Order, cursor_codec=ephemeral_cursor_codec),
                other_probe,
            ),
        )


@pytest.fixture
async def cancel_read(
    request: pytest.FixtureRequest, stores: tuple[ObservedStore, ObservedStore], pg_admin_uri: str
) -> AsyncIterator[tuple[Callable[[], Awaitable[object]], Callable[[], Awaitable[object]]]]:
    _, secondary = stores
    if request.param == "close":
        probe = secondary.probe
        probe.allow_close.clear()
        yield secondary.repository.read, probe.close_started.wait
        return

    table = secondary.repository.table
    admin = create_async_engine(pg_admin_uri, poolclass=NullPool)
    try:
        async with admin.begin() as conn:
            await conn.execute(table.insert().values(id=1, label="locked"))
        async with admin.begin() as conn:
            await conn.execute(select(table.c.id).where(table.c.id == 1).with_for_update())
            yield secondary.repository.lock_row, RowLock(conn).wait_for_reader
    finally:
        await admin.dispose()


@pytest.fixture
def close_timeout(stores: tuple[ObservedStore, ObservedStore]) -> None:
    _, secondary = stores
    secondary.probe.close_times_out = True


@pytest.fixture
async def writes(
    pg_admin_uri: str, store_schema: StoreSchema, observed_store: OpenStore
) -> AsyncIterator[Writes]:
    uri_b = os.environ.get("LOOM_PG_IT_URI_B", pg_admin_uri)
    async with (
        store_schema(pg_admin_uri, DEFAULT_STORE, Order) as primary_metadata,
        store_schema(uri_b, DEFAULT_STORE, Order) as audit_metadata,
        observed_store(pg_admin_uri, DEFAULT_STORE, primary_metadata) as primary,
        observed_store(uri_b, AUDIT, audit_metadata) as secondary,
    ):
        manager, probe = primary
        audit_manager, audit_probe = secondary
        cursor = CursorCodec.disabled()
        main = Parcels(manager, Order, cursor_codec=cursor)
        audit = Parcels(audit_manager, Order, cursor_codec=cursor)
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


@pytest.fixture(params=["owned-reader", "held-reader"], ids=["owned-reader", "held-reader"])
def reader_boundary(
    writes: Writes, request: pytest.FixtureRequest
) -> tuple[AbstractAsyncContextManager[object], Budget]:
    if request.param == "held-reader":
        return SQLAlchemyUnitOfWork(writes.main.session_manager), UNUSED_CONNECTION
    return nullcontext(), UNUSED


@pytest.fixture
def refused_write(
    writes: Writes,
    request: pytest.FixtureRequest,
) -> Callable[[], Awaitable[None]]:
    calls = {
        "sibling": writes.sibling_create,
        "other-store": writes.main_create,
        "decorated": writes.audit.create_parcel,
        "transactional": writes.service.create_cached,
        "use-case": writes.write_use_case,
        "dispatch": writes.queue,
        "unit-of-work": writes.enter_uow,
        "single-store": writes.enter_single_store,
    }
    entry = request.param
    if entry == "super":
        return writes.audit.try_super_create
    return partial(writes.audit.during_read, calls[entry])
