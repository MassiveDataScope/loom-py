from __future__ import annotations

import asyncio
import base64
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from datetime import timedelta
from functools import partial
from typing import Any, Protocol, cast
from uuid import uuid4

import pytest
from sqlalchemy import MetaData, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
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
from tests.helpers.composition import Serving, composition_project, store_context
from tests.helpers.persistence import open_session_manager_at
from tests.unit.core.cache._doubles import CountingCacheStore
from tests.unit.core.repository.contract._doubles import AcmeContractOrder, BackendCase
from tests.unit.core.repository.sqlalchemy._doubles import RaisedChain

from ._doubles import (
    _NOTE_TEARDOWN_STATEMENTS,
    _PASSWORD,
    _RLS_STATEMENTS,
    _ROLE,
    _START,
    FIRST_IBAN,
    SECOND_IBAN,
    AcmeAsset,
    AcmeBulkSku,
    AcmeBulkTag,
    CreateReading,
    CreateTag,
    GeneratedRow,
    InvocationTable,
    Measurement,
    Note,
    NoteRepository,
    Reading,
    Sample,
    SessionProbe,
    TracedResolver,
    TransactionTrace,
    Vault,
    VaultCustomer,
    VaultInvoice,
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
async def invocation_manager(pg_admin_uri: str) -> AsyncIterator[SessionManager]:
    manager = open_session_manager_at(
        pg_admin_uri, pool=make(PoolConfig, size=2, max_overflow=0, timeout=5)
    )
    try:
        yield manager
    finally:
        await manager.close()


@pytest.fixture
async def invocation_observer(pg_admin_uri: str) -> AsyncIterator[AsyncEngine]:
    """Observe committed rows through a separate engine."""
    engine = create_async_engine(pg_admin_uri, poolclass=NullPool)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
async def invocation_table(
    invocation_manager: SessionManager, invocation_observer: AsyncEngine
) -> AsyncIterator[InvocationTable]:
    name = f"loom_it_scope_{uuid4().hex[:12]}"
    async with invocation_observer.begin() as conn:
        await conn.execute(
            text(
                f"CREATE TABLE {name}"
                " (id int PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, payload text)"
            )
        )
    try:
        yield InvocationTable(name, invocation_manager, invocation_observer)
    finally:
        async with invocation_observer.begin() as conn:
            await conn.execute(text(f"DROP TABLE IF EXISTS {name}"))


@pytest.fixture
async def bulk_manager(pg_admin_uri: str) -> AsyncIterator[SessionManager]:
    reset_registry()
    compile_all(AcmeBulkSku, AcmeBulkTag, GeneratedRow)
    session_manager = open_session_manager_at(
        pg_admin_uri, pool=make(PoolConfig, size=1, max_overflow=0, pre_ping=False)
    )
    async with session_manager.engine.begin() as conn:
        await conn.run_sync(get_metadata().drop_all)
        await conn.run_sync(get_metadata().create_all)
    try:
        yield session_manager
    finally:
        async with session_manager.engine.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
        await session_manager.close()
        reset_registry()


@pytest.fixture
def statements(bulk_manager: SessionManager) -> Iterator[list[str]]:
    captured: list[str] = []

    def _statement(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> None:
        captured.append(statement)

    def _begin(conn: Any) -> None:
        captured.append("BEGIN")

    def _commit(conn: Any) -> None:
        captured.append("COMMIT")

    sync_engine = bulk_manager.engine.sync_engine
    listeners = (("before_cursor_execute", _statement), ("begin", _begin), ("commit", _commit))
    for name, listener in listeners:
        event.listen(sync_engine, name, listener)
    yield captured
    for name, listener in listeners:
        event.remove(sync_engine, name, listener)


@pytest.fixture
def skus(
    bulk_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
) -> SQLAlchemyRepository[AcmeBulkSku, int]:
    return SQLAlchemyRepository(
        session_manager=bulk_manager, model=AcmeBulkSku, cursor_codec=ephemeral_cursor_codec
    )


@pytest.fixture
def tags(
    bulk_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
) -> SQLAlchemyRepository[AcmeBulkTag, int]:
    return SQLAlchemyRepository(bulk_manager, AcmeBulkTag, cursor_codec=ephemeral_cursor_codec)


@pytest.fixture
async def unordered_tags(
    pg_admin_uri: str, bulk_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
) -> AsyncIterator[SQLAlchemyRepository[AcmeBulkTag, int]]:
    manager = open_session_manager_at(pg_admin_uri, use_insertmanyvalues=False)
    try:
        yield SQLAlchemyRepository(manager, AcmeBulkTag, cursor_codec=ephemeral_cursor_codec)
    finally:
        await manager.close()


@pytest.fixture
def generated_rows(
    bulk_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
) -> SQLAlchemyRepository[GeneratedRow, int]:
    return SQLAlchemyRepository(bulk_manager, GeneratedRow, cursor_codec=ephemeral_cursor_codec)


@pytest.fixture
def reversed_sku_returning(bulk_manager: SessionManager) -> Iterator[None]:
    def reorder(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> tuple[str, Any]:
        if statement.startswith("INSERT INTO loom_it_bulk_skus") and "RETURNING" in statement:
            statement = f"WITH inserted AS ({statement}) SELECT * FROM inserted ORDER BY id"
        return statement, parameters

    engine = bulk_manager.engine.sync_engine
    event.listen(engine, "before_cursor_execute", reorder, retval=True)
    yield
    event.remove(engine, "before_cursor_execute", reorder)


@pytest.fixture
async def insert_path(
    request: pytest.FixtureRequest, bulk_manager: SessionManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    dialect = bulk_manager.engine.dialect
    match request.param:
        case "chunked":
            monkeypatch.setattr(dialect, "insertmanyvalues_max_parameters", 6)
        case "fallback":
            async with bulk_manager.engine.begin() as conn:
                await conn.execute(
                    text(
                        "CREATE OR REPLACE FUNCTION pg_temp.rewrite_bulk_tag() RETURNS trigger "
                        "LANGUAGE plpgsql AS $$ "
                        "BEGIN NEW.label = upper(NEW.label); RETURN NEW; END $$"
                    )
                )
                await conn.execute(
                    text(
                        "CREATE TRIGGER rewrite_bulk_tag BEFORE INSERT ON loom_it_bulk_tags "
                        "FOR EACH ROW EXECUTE FUNCTION pg_temp.rewrite_bulk_tag()"
                    )
                )
            monkeypatch.setattr(dialect, "insert_returning", False)


@pytest.fixture
def tag_insert(
    request: pytest.FixtureRequest, tags: SQLAlchemyRepository[AcmeBulkTag, int]
) -> Callable[[], Awaitable[tuple[AcmeBulkTag, ...]]]:
    if isinstance(request.param, CreateTag):
        data = request.param

        async def create() -> tuple[AcmeBulkTag, ...]:
            return (await tags.create(data),)

        return create
    batch, conflict = request.param
    return partial(tags.create_many, batch, on_conflict=conflict)


@pytest.fixture
def write_owner(
    request: pytest.FixtureRequest, bulk_manager: SessionManager
) -> AbstractAsyncContextManager[object]:
    if request.param == "enlisted":
        return SQLAlchemyUnitOfWork(bulk_manager)
    return nullcontext()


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
        enforces_unique=True,
        unit_of_work=lambda repo: SQLAlchemyUnitOfWork(repo.session_manager),
    )


@pytest.fixture
async def session_probe(bulk_manager: SessionManager) -> AsyncIterator[SessionProbe]:
    probe = SessionProbe()
    factory = bulk_manager.session_factory
    session_class = factory.class_
    factory.class_ = probe.instrument()
    pool = bulk_manager.engine.sync_engine.pool
    event.listen(pool, "checkout", probe.checkout)
    event.listen(pool, "checkin", probe.checkin)
    try:
        yield probe
    finally:
        probe.allow_close.set()
        for session in probe.sessions:
            if session not in probe.closed:
                await session.close()
        event.remove(pool, "checkout", probe.checkout)
        event.remove(pool, "checkin", probe.checkin)
        factory.class_ = session_class


@pytest.fixture
async def blocked_insert(
    pg_admin_uri: str, bulk_manager: SessionManager
) -> AsyncIterator[AsyncConnection]:
    observer = create_async_engine(pg_admin_uri, poolclass=NullPool)
    try:
        async with observer.begin() as conn:
            await conn.execute(text("LOCK TABLE loom_it_bulk_skus IN SHARE MODE"))
            yield conn
    finally:
        await observer.dispose()


@pytest.fixture
def transaction_trace(
    bulk_manager: SessionManager, skus: SQLAlchemyRepository[AcmeBulkSku, int]
) -> Iterator[TransactionTrace]:
    trace: list[str] = []
    cache = CountingCacheStore()
    repository = CachedRepository(
        skus,
        config=make(CacheConfig, enabled=True),
        cache=cache,
        dependency_resolver=TracedResolver(cache, trace),
    )
    service = TransactionTrace(bulk_manager, repository, trace)
    engine = bulk_manager.engine.sync_engine
    event.listen(engine, "commit", service.committed)
    event.listen(engine, "rollback", service.rolled_back)
    yield service
    event.remove(engine, "commit", service.committed)
    event.remove(engine, "rollback", service.rolled_back)


_FIELD_KEYS = {
    "k1": base64.b64encode(bytes(range(32))).decode(),
    "k2": base64.b64encode(bytes(range(32, 64))).decode(),
}
_VAULT_ROLE = "loom_it_vault"
_DROP_VAULT = (
    "DROP TABLE IF EXISTS loom_it_vault_invoices",
    "DROP TABLE IF EXISTS loom_it_vault_customers",
    f"DROP ROLE IF EXISTS {_VAULT_ROLE}",
)
_VAULT_SETUP = (
    f"CREATE ROLE {_VAULT_ROLE} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '{_VAULT_ROLE}'",
    f"GRANT USAGE, CREATE ON SCHEMA public TO {_VAULT_ROLE}",
)
_VAULT_TEARDOWN = (f"DROP OWNED BY {_VAULT_ROLE}", *_DROP_VAULT)


class OpenVault(Protocol):
    def __call__(
        self, current_key_id: str = "k1", key_ids: tuple[str, ...] = ("k1",)
    ) -> AbstractAsyncContextManager[Vault]: ...


@pytest.fixture
async def open_vault(pg_admin_uri: str) -> AsyncIterator[OpenVault]:
    """Start an application on the vault tables, holding the keys *key_ids*.

    It connects as a role that row-level security binds, as a Postgres store requires.
    The tables outlive each application, so a second one reads what the first stored.
    """

    url = _as_role(pg_admin_uri, _VAULT_ROLE, _VAULT_ROLE)

    @asynccontextmanager
    async def opened(
        current_key_id: str = "k1", key_ids: tuple[str, ...] = ("k1",)
    ) -> AsyncIterator[Vault]:
        keys = {key_id: f"${{secrets:field_{key_id}}}" for key_id in key_ids}
        context = store_context(
            stores={
                "default": {"backend": "sqlalchemy", "url": url},
                "settings": {
                    "cursors": {"signing": "ephemeral"},
                    "encryption": {"current_key_id": current_key_id, "keys": keys},
                },
            },
            secrets={f"field_{key_id}": {"value": _FIELD_KEYS[key_id]} for key_id in key_ids},
            services={"api": {"secrets": [f"field_{key_id}" for key_id in key_ids]}},
        ).serving("api")
        application = composition_project(context).compose(Serving(VaultCustomer, VaultInvoice))
        async with application.running() as running:
            yield make(
                Vault,
                invoices=running.repositories[VaultInvoice],
                customers=running.repositories[VaultCustomer],
                manager=running.kernel.container.resolve(SessionManager),
            )

    await _run(pg_admin_uri, (*_DROP_VAULT, *_VAULT_SETUP))
    try:
        yield opened
    finally:
        await _run(pg_admin_uri, _VAULT_TEARDOWN)


@pytest.fixture
async def vault(open_vault: OpenVault) -> AsyncIterator[Vault]:
    async with open_vault() as opened:
        yield opened


@pytest.fixture
async def duplicate_number(vault: Vault) -> RaisedChain:
    """What a second invoice with a taken number raises."""
    await vault.invoices.create({"number": "F-1", "iban": FIRST_IBAN})
    with pytest.raises(Exception) as raised:
        await vault.invoices.create({"number": "F-1", "iban": SECOND_IBAN})
    return RaisedChain(raised.value)


@pytest.fixture
async def rotated_vault(open_vault: OpenVault) -> AsyncIterator[Vault]:
    """An invoice sealed under ``k1``, then the application restarted sealing under ``k2``."""
    async with open_vault() as before:
        await before.created()
    async with open_vault(current_key_id="k2", key_ids=("k1", "k2")) as after:
        yield after


@pytest.fixture
async def rekeyed_vault(open_vault: OpenVault) -> AsyncIterator[Vault]:
    """Three invoices sealed under ``k1``, in an application that now seals under ``k2``."""
    async with open_vault() as before:
        await before.invoices.create({"iban": FIRST_IBAN})
        await before.invoices.create({"iban": SECOND_IBAN, "notes": "paid"})
        await before.invoices.create({"iban": FIRST_IBAN})
    async with open_vault(current_key_id="k2", key_ids=("k1", "k2")) as after:
        yield after


@pytest.fixture
async def resealed_vault(open_vault: OpenVault, rekeyed_vault: Vault) -> AsyncIterator[Vault]:
    """The rekeyed invoices re-sealed in batches, read by an application holding ``k2`` alone."""
    await rekeyed_vault.resealer().reseal(batch_size=2)
    async with open_vault(current_key_id="k2", key_ids=("k2",)) as after:
        yield after
