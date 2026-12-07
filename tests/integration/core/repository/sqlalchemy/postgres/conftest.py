from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any, cast

import pytest
from sqlalchemy import MetaData, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from loom.core.cache import (
    CacheConfig,
    CachedRepository,
    CacheGateway,
    CacheStore,
    GenerationalDependencyResolver,
)
from loom.core.model import BaseModel
from loom.core.stores.database import PoolConfig
from loom.core.stores.repository import (
    CursorCodec,
    Repository,
)
from loom.core.stores.repository.capabilities import BulkCreatable, Creatable, Readable, Updatable
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_metadata, reset_registry
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make
from tests.helpers.persistence import open_session_manager_at
from tests.unit.core.repository.contract._doubles import AcmeContractOrder, BackendCase

from ._doubles import (
    _NOTE_TEARDOWN_STATEMENTS,
    _PASSWORD,
    _RLS_STATEMENTS,
    _ROLE,
    _START,
    AcmeAsset,
    AcmeBulkSku,
    CreateReading,
    Measurement,
    Note,
    NoteRepository,
    Reading,
    Sample,
    _note_scope_settings,
    _reading_scope_settings,
)

URI_ENV_VAR = "LOOM_PG_IT_URI"
COMPOSE_COMMAND = "docker compose -f docker-compose.local.yaml up -d postgres"
APP_ROLE = "loom_it_app"
APP_PASSWORD = "loom_it_app"
PLATFORM_ROLE = "loom_it_platform"
PLATFORM_PASSWORD = "loom_it_platform"
ROWS_TABLE = "loom_it_rows"
TENANT_SETTING = "app.tenant_id"

_SETUP_STATEMENTS = (
    f"DROP TABLE IF EXISTS {ROWS_TABLE}",
    f"DROP ROLE IF EXISTS {APP_ROLE}",
    f"DROP ROLE IF EXISTS {PLATFORM_ROLE}",
    f"CREATE ROLE {APP_ROLE} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '{APP_PASSWORD}'",
    f"CREATE ROLE {PLATFORM_ROLE} LOGIN NOSUPERUSER BYPASSRLS PASSWORD '{PLATFORM_PASSWORD}'",
    f"CREATE TABLE {ROWS_TABLE}"
    " (id serial PRIMARY KEY, tenant_id text NOT NULL, payload text NOT NULL)",
    f"ALTER TABLE {ROWS_TABLE} ENABLE ROW LEVEL SECURITY",
    f"ALTER TABLE {ROWS_TABLE} FORCE ROW LEVEL SECURITY",
    f"CREATE POLICY tenant_rows ON {ROWS_TABLE}"
    f" USING (tenant_id = NULLIF(current_setting('{TENANT_SETTING}', true), ''))"
    f" WITH CHECK (tenant_id = NULLIF(current_setting('{TENANT_SETTING}', true), ''))",
    f"GRANT SELECT, INSERT ON {ROWS_TABLE} TO {APP_ROLE}",
    f"GRANT USAGE ON SEQUENCE {ROWS_TABLE}_id_seq TO {APP_ROLE}",
    f"GRANT SELECT ON {ROWS_TABLE} TO {PLATFORM_ROLE}",
    f"INSERT INTO {ROWS_TABLE} (tenant_id, payload) VALUES ('a', 'a1'), ('a', 'a2'), ('b', 'b1')",
)

_TEARDOWN_STATEMENTS = (
    f"DROP TABLE IF EXISTS {ROWS_TABLE}",
    f"DROP OWNED BY {APP_ROLE}",
    f"DROP OWNED BY {PLATFORM_ROLE}",
    f"DROP ROLE IF EXISTS {APP_ROLE}",
    f"DROP ROLE IF EXISTS {PLATFORM_ROLE}",
)


async def _run(uri: str, statements: tuple[str, ...]) -> None:
    engine = create_async_engine(uri, poolclass=NullPool)
    try:
        async with engine.begin() as conn:
            for statement in statements:
                await conn.execute(text(statement))
    finally:
        await engine.dispose()


async def _connection_problem(uri: str) -> str | None:
    try:
        await _run(uri, ("SELECT 1",))
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"
    return None


@pytest.fixture(scope="session")
def pg_admin_uri() -> str:
    uri = os.environ.get(URI_ENV_VAR)
    if not uri:
        pytest.skip(
            f"{URI_ENV_VAR} is not set; start Postgres with `{COMPOSE_COMMAND}` and export it"
        )
    problem = asyncio.run(_connection_problem(uri))
    if problem is not None:
        pytest.skip(
            f"Postgres at ${URI_ENV_VAR} is not reachable ({problem});"
            f" start it with `{COMPOSE_COMMAND}`"
        )
    return uri


def _as_role(admin_uri: str, role: str, password: str) -> str:
    return (
        make_url(admin_uri)
        .set(username=role, password=password)
        .render_as_string(hide_password=False)
    )


@pytest.fixture(scope="session")
def pg_schema(pg_admin_uri: str) -> Iterator[None]:
    asyncio.run(_run(pg_admin_uri, _SETUP_STATEMENTS))
    try:
        yield
    finally:
        asyncio.run(_run(pg_admin_uri, _TEARDOWN_STATEMENTS))


@pytest.fixture(scope="session")
def pg_app_uri(pg_admin_uri: str, pg_schema: None) -> str:
    return _as_role(pg_admin_uri, APP_ROLE, APP_PASSWORD)


@pytest.fixture(scope="session")
def pg_platform_uri(pg_admin_uri: str, pg_schema: None) -> str:
    return _as_role(pg_admin_uri, PLATFORM_ROLE, PLATFORM_PASSWORD)


@pytest.fixture
def skus(
    manager: SessionManager, ephemeral_cursor_codec: CursorCodec
) -> SQLAlchemyRepository[AcmeBulkSku, int]:
    return SQLAlchemyRepository(
        session_manager=manager, model=AcmeBulkSku, cursor_codec=ephemeral_cursor_codec
    )


@pytest.fixture
async def note_repository(
    pg_admin_uri: str, ephemeral_cursor_codec: CursorCodec
) -> AsyncIterator[NoteRepository]:
    reset_registry()
    compile_all(Note)
    admin = create_async_engine(pg_admin_uri, poolclass=NullPool)
    try:
        async with admin.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
            await conn.run_sync(get_metadata().create_all)
    finally:
        await admin.dispose()
    await _run(pg_admin_uri, _RLS_STATEMENTS)
    reader_uri = (
        make_url(pg_admin_uri)
        .set(username=_ROLE, password=_PASSWORD)
        .render_as_string(hide_password=False)
    )
    manager = open_session_manager_at(
        reader_uri,
        # Two: a custom read opens its own session beside an open transaction.
        pool=PoolConfig(size=2, max_overflow=0, pre_ping=False),
        session_settings=_note_scope_settings,
    )
    try:
        yield NoteRepository(
            session_manager=manager, model=Note, cursor_codec=ephemeral_cursor_codec
        )
    finally:
        await manager.close()
        await _run(pg_admin_uri, _NOTE_TEARDOWN_STATEMENTS)
        reset_registry()


@pytest.fixture
async def asset_repository(
    pg_admin_uri: str, ephemeral_cursor_codec: CursorCodec
) -> AsyncIterator[SQLAlchemyRepository[AcmeAsset, int]]:
    reset_registry()
    compile_all(AcmeAsset)
    manager = open_session_manager_at(
        pg_admin_uri, pool=PoolConfig(size=1, max_overflow=0, pre_ping=False)
    )
    async with manager.engine.begin() as conn:
        await conn.run_sync(get_metadata().drop_all)
        await conn.run_sync(get_metadata().create_all)
    try:
        yield SQLAlchemyRepository(
            session_manager=manager,
            model=AcmeAsset,
            cursor_codec=ephemeral_cursor_codec,
        )
    finally:
        async with manager.engine.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
        await manager.close()
        reset_registry()


@pytest.fixture
async def measurement_repository(
    pg_admin_uri: str, ephemeral_cursor_codec: CursorCodec
) -> AsyncIterator[SQLAlchemyRepository[Measurement, int]]:
    reset_registry()
    compile_all(Measurement)
    manager = open_session_manager_at(
        pg_admin_uri, pool=PoolConfig(size=1, max_overflow=0, pre_ping=False)
    )
    async with manager.engine.begin() as conn:
        await conn.run_sync(get_metadata().drop_all)
        await conn.run_sync(get_metadata().create_all)
    try:
        yield SQLAlchemyRepository(
            session_manager=manager,
            model=Measurement,
            cursor_codec=ephemeral_cursor_codec,
        )
    finally:
        async with manager.engine.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
        await manager.close()
        reset_registry()


@pytest.fixture
async def reading_repository(
    pg_admin_uri: str, ephemeral_cursor_codec: CursorCodec
) -> AsyncIterator[SQLAlchemyRepository[Reading, int]]:
    reset_registry()
    compile_all(Reading)
    manager = open_session_manager_at(
        pg_admin_uri,
        pool=PoolConfig(size=1, max_overflow=0, pre_ping=False),
        session_settings=_reading_scope_settings,
    )
    async with manager.engine.begin() as conn:
        await conn.run_sync(get_metadata().drop_all)
        await conn.run_sync(get_metadata().create_all)
    repo: SQLAlchemyRepository[Reading, int] = SQLAlchemyRepository(
        session_manager=manager, model=Reading, cursor_codec=ephemeral_cursor_codec
    )
    stamps = [_START + timedelta(minutes=minutes) for minutes in (5, 1, 3, 1, 4)]
    await repo.create_many([CreateReading(taken_at=stamp) for stamp in stamps])
    try:
        yield repo
    finally:
        async with manager.engine.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
        await manager.close()
        reset_registry()


@pytest.fixture
async def sample_repository(
    pg_admin_uri: str, ephemeral_cursor_codec: CursorCodec
) -> AsyncIterator[SQLAlchemyRepository[Sample, int]]:
    reset_registry()
    compile_all(Sample)
    manager = open_session_manager_at(
        pg_admin_uri, pool=PoolConfig(size=1, max_overflow=0, pre_ping=False)
    )
    async with manager.engine.begin() as conn:
        await conn.run_sync(get_metadata().drop_all)
        await conn.run_sync(get_metadata().create_all)
    try:
        yield SQLAlchemyRepository(
            session_manager=manager, model=Sample, cursor_codec=ephemeral_cursor_codec
        )
    finally:
        async with manager.engine.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
        await manager.close()
        reset_registry()


@pytest.fixture
async def cached_notes(
    note_repository: NoteRepository,
) -> AsyncIterator[CachedRepository[Note, Any, Any, int]]:
    CacheGateway.configure(
        {
            "default": {"cache": "aiocache.SimpleMemoryCache"},
            "cache_scope_data": {
                "cache": "aiocache.SimpleMemoryCache",
                "serializer": {"class": "loom.core.cache.serializer.MsgspecSerializer"},
                "namespace": "cache_scope_data",
            },
            "cache_scope_counters": {
                "cache": "aiocache.SimpleMemoryCache",
                "namespace": "cache_scope_counters",
            },
        }
    )
    data = CacheGateway(alias="cache_scope_data")
    counters = CacheGateway(alias="cache_scope_counters")
    config = CacheConfig(
        enabled=True,
        aiocache_alias="cache_scope_data",
        counter_alias="cache_scope_counters",
        default_ttl=120,
        default_list_ttl=60,
    )
    try:
        yield CachedRepository(
            repository=cast(Repository[Note, Any, Any, int], note_repository),
            config=config,
            cache=cast(CacheStore, data),
            dependency_resolver=GenerationalDependencyResolver(cast(CacheStore, counters)),
        )
    finally:
        await data.clear()
        await counters.clear()
        await data.close()
        await counters.close()


@pytest.fixture
async def cached_readings(
    reading_repository: SQLAlchemyRepository[Reading, int],
) -> AsyncIterator[CachedRepository[Reading, Any, Any, int]]:
    CacheGateway.configure(
        {
            "default": {"cache": "aiocache.SimpleMemoryCache"},
            "cursor_scope_data": {
                "cache": "aiocache.SimpleMemoryCache",
                "serializer": {"class": "loom.core.cache.serializer.MsgspecSerializer"},
                "namespace": "cursor_scope_data",
            },
            "cursor_scope_counters": {
                "cache": "aiocache.SimpleMemoryCache",
                "namespace": "cursor_scope_counters",
            },
        }
    )
    data, counters = (
        CacheGateway(alias="cursor_scope_data"),
        CacheGateway(alias="cursor_scope_counters"),
    )
    config = CacheConfig(
        enabled=True,
        aiocache_alias="cursor_scope_data",
        counter_alias="cursor_scope_counters",
        default_ttl=120,
        default_list_ttl=60,
    )
    try:
        yield CachedRepository(
            repository=cast(Repository[Reading, Any, Any, int], reading_repository),
            config=config,
            cache=cast(CacheStore, data),
            dependency_resolver=GenerationalDependencyResolver(cast(CacheStore, counters)),
        )
    finally:
        await data.clear()
        await counters.clear()
        await data.close()
        await counters.close()


@pytest.fixture
def case(pg_admin_uri: str, ephemeral_cursor_codec: CursorCodec) -> BackendCase:
    @asynccontextmanager
    async def open_sql(model: type[BaseModel]) -> AsyncIterator[SQLAlchemyRepository[Any, Any]]:
        metadata = MetaData()
        compile_all(model, metadata=metadata)
        manager = open_session_manager_at(pg_admin_uri, metadata=metadata)
        try:
            async with manager.engine.begin() as conn:
                await conn.run_sync(metadata.drop_all)
                await conn.run_sync(metadata.create_all)
            yield SQLAlchemyRepository(
                session_manager=manager,
                model=model,
                cursor_codec=ephemeral_cursor_codec,
            )
        finally:
            async with manager.engine.begin() as conn:
                await conn.run_sync(metadata.drop_all)
            await manager.close()

    return make(
        BackendCase,
        name="postgres",
        repository_factory=open_sql,
        model=AcmeContractOrder,
        capabilities=frozenset({Creatable, BulkCreatable, Readable, Updatable}),
        transactions=True,
        composite_keys=True,
        unit_of_work=lambda repo: SQLAlchemyUnitOfWork(repo.session_manager),
    )
