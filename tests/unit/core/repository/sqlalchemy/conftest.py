from __future__ import annotations

import base64
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Annotated, Any, Protocol, cast

import httpx
import msgspec
import pytest
from sqlalchemy import Engine, MetaData, create_engine, event, insert, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from sqlalchemy.orm import Session

from loom.composition import AppConfig, Application
from loom.core.config import ConfigContext
from loom.core.model import BaseModel, Field, Integer, LoomStruct
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.encryption import FieldCipher
from loom.core.stores.plugin import StorePlugin, StoreWiring
from loom.core.stores.profile import SERVER_PROFILE, STREAMING_PROFILE
from loom.core.stores.repository import (
    CursorCodec,
)
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.repository.query import (
    FilterGroup,
    FilterOp,
    FilterParams,
    FilterSpec,
    PageParams,
    QuerySpec,
    SortSpec,
)
from loom.core.stores.uow.scope import InvocationScope
from loom.stores.sqlalchemy.encrypted import CIPHER_KEY
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from loom.stores.sqlalchemy.query_compiler.filters import FilterCompiler
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import SqlCompilation, compile_all, get_metadata, reset_registry
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.session_settings import SessionSettings, install_session_settings
from loom.stores.sqlalchemy.transactional import transactional
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory
from loom.streaming.nodes._table import IntoTable
from loom.streaming.nodes._table.config import TableSinkConfigs
from loom.testing import HttpTestHarness, make
from tests.helpers.composition import (
    SQLITE_STORE,
    ExecutorCommits,
    Serving,
    composition_project,
    store_context,
)
from tests.helpers.persistence import SessionManagerAt, build_backend, catalog_of
from tests.unit.core._doubles import SQLiteStatementRecorder
from tests.unit.core.conftest import SessionManagerFactory

from ...conftest import RecordingSession, RecordingSessionManager
from ._doubles import (
    _RANKS,
    AUDIT,
    RaisedChain,
    RepositoryModel,
    TypedRepositoryFor,
    _Asset,
    _AuditRows,
    _Badge,
    _Case,
    _CreateRow,
    _Customer,
    _Doc,
    _Invoice,
    _InvoiceApi,
    _Item,
    _Mark,
    _OffsetRow,
    _Pass,
    _Payee,
    _Row,
    _Seat,
    _Slot,
    _Stores,
    _Swatch,
    _Tag,
    _Ticket,
    _TypedBadge,
)


class _DummyModel(BaseModel):
    __tablename__ = "dummies"
    id: Annotated[int, Integer, Field(primary_key=True, autoincrement=True)] = msgspec.UNSET


@pytest.fixture
def sqlite_engine() -> Iterator[Engine]:
    """Keep the in-memory database available until the test finishes."""
    engine = create_engine("sqlite://")
    yield engine
    engine.dispose()


@pytest.fixture(params=[":memory:", "savepoint.db"], ids=["memory", "file"])
def sqlite_savepoint_engine(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Engine]:
    """Open a plain SQLAlchemy engine for each SQLite storage mode."""
    database = request.param if request.param == ":memory:" else tmp_path / request.param
    engine = create_engine(f"sqlite:///{database}")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE orders (id INTEGER PRIMARY KEY)")
        yield engine
    finally:
        engine.dispose()


@pytest.fixture
def settings_session(sqlite_engine: Engine) -> Callable[[SessionSettings], Session]:
    """Open a session with its own settings listener."""

    def build(provider: SessionSettings) -> Session:
        session_class = type("SettingsSession", (Session,), {})
        install_session_settings(session_class, provider)
        return session_class(sqlite_engine)

    return build


DriverArguments = Callable[[AsyncEngine], Awaitable[dict[str, Any]]]


class _Connected(Exception):
    """Stops a connection attempt once the driver arguments are recorded."""


@pytest.fixture
def driver_arguments() -> DriverArguments:
    """What *engine* hands its driver's ``connect()``; the engine is disposed."""

    async def connect(engine: AsyncEngine) -> dict[str, Any]:
        received: dict[str, Any] = {}

        def stop(dialect: Any, record: Any, cargs: Any, cparams: dict[str, Any]) -> None:
            received.update(cparams)
            raise _Connected

        event.listen(engine.sync_engine, "do_connect", stop)
        with pytest.raises(_Connected):
            await engine.connect()
        await engine.dispose()
        return received

    return connect


class MockSessionManager:
    compilation = SqlCompilation.for_metadata(get_metadata())
    store = DEFAULT_STORE
    engine = SimpleNamespace(url=make_url("sqlite+aiosqlite://"), sync_engine=object())

    # The real lookups: they need only ``store`` and the manager's identity.
    active_session = SessionManager.active_session
    joined_session = SessionManager.joined_session
    operation_session = SessionManager.operation_session

    def __init__(self, session: Any) -> None:
        self._session = session

    @asynccontextmanager
    async def session(
        self, *, close: Callable[[AsyncSession], Awaitable[None]] | None = None
    ) -> AsyncIterator[AsyncSession]:
        try:
            yield self._session
        finally:
            if close is not None:
                await close(self._session)

    def current_settings(self) -> dict[str, str]:
        return {}


@pytest.fixture(autouse=True)
def _compiled_dummy_model() -> Any:
    reset_registry()
    compile_all(_DummyModel)
    yield
    reset_registry(naming_convention=None)


@pytest.fixture
def dummy_model() -> type:
    return _DummyModel


@pytest.fixture
def mock_session_manager(session_double: RecordingSession) -> MockSessionManager:
    return MockSessionManager(session_double)


# ---------------------------------------------------------------------------
# ``@transactional`` harness: session manager, owners and their dependencies
# ---------------------------------------------------------------------------


class PostCommitDependency:
    """A dependency that reacts to the committed transaction."""

    def __init__(self, log: list[str], name: str) -> None:
        self._log = log
        self._name = name
        self.events: tuple[MutationEvent, ...] | None = None

    async def on_transaction_committed(self, events: tuple[MutationEvent, ...]) -> None:
        self.events = events
        self._log.append(self._name)


class PlainCollaborator:
    """A dependency that is not a post-commit destination."""

    def __init__(self, log: list[str]) -> None:
        self._log = log

    async def refresh(self) -> None:
        self._log.append("refresh")


class PostCommitService:
    """Service that owns the transaction and two post-commit dependencies."""

    def __init__(self, session_manager: Any, log: list[str]) -> None:
        self.session_manager = session_manager
        self.log = log
        self.dependency_a = PostCommitDependency(log, "dep_a")
        self.dependency_b = PostCommitDependency(log, "dep_b")
        self.owner_error: Exception | None = None

    async def on_transaction_committed(self, events: tuple[MutationEvent, ...]) -> None:
        self.log.append("owner")
        if self.owner_error is not None:
            raise self.owner_error

    @transactional
    async def execute(self) -> str:
        self.log.append("body")
        return "ok"

    @transactional
    async def fail(self) -> None:
        raise RuntimeError("boom")


class OuterService:
    """Service whose transactional method delegates to another transactional one."""

    def __init__(self, session_manager: Any, log: list[str]) -> None:
        self.session_manager = session_manager
        self.log = log
        self.inner = PostCommitService(session_manager, log)

    async def on_transaction_committed(self, events: tuple[MutationEvent, ...]) -> None:
        self.log.append("outer")

    @transactional
    async def execute(self) -> str:
        return await self.inner.execute()


class ServiceWithMixedDependencies:
    """Service holding a post-commit destination among unrelated attributes."""

    def __init__(self, session_manager: Any, log: list[str]) -> None:
        self.session_manager = session_manager
        self.log = log
        self.repository = PostCommitDependency(log, "repository")
        self.collaborator = PlainCollaborator(log)
        self.retries = 3
        self.fallback = self  # a back-reference: still one hook, not two

    async def on_transaction_committed(self, events: tuple[MutationEvent, ...]) -> None:
        self.log.append("owner")

    @transactional
    async def execute(self) -> None:
        scope = InvocationScope.find_current()
        assert scope is not None
        scope.collect_mutation(
            lambda: make(MutationEvent, entity="incident", op="update", ids=(7,))
        )


class RepositoryWithTransactionalMethod(SQLAlchemyRepository[msgspec.Struct, int]):
    """A repository that wrongly declares its own transaction boundary."""

    @transactional
    async def execute(self) -> str:
        return "ok"


class ServiceWithoutSessionManager:
    """A service wired without the collaborator the decorator needs."""

    @transactional
    async def execute(self) -> str:
        return "ok"


class NestedService:
    """Service whose transactional method calls another of its own."""

    def __init__(self, session_manager: Any) -> None:
        self.session_manager = session_manager

    @transactional
    async def inner(self) -> str:
        return "inner"

    @transactional
    async def outer(self) -> str:
        return await self.inner()


class ServiceProbingItsRepository:
    """Service that asks its repository whether the session is the caller's."""

    def __init__(self, session_manager: Any, repository: Any) -> None:
        self.session_manager = session_manager
        self.repository = repository
        self.inside: bool | None = None

    @transactional
    async def execute(self) -> None:
        self.inside = self.repository.has_caller_scoped_session()


@pytest.fixture
def log() -> list[str]:
    return []


@pytest.fixture
def recording_session(session_double: RecordingSession, log: list[str]) -> RecordingSession:
    """A session double that records its commit in ``log``."""

    async def _commit() -> None:
        log.append("commit")

    session_double.run_on("commit", _commit)
    return session_double


@pytest.fixture
def logging_session_manager(
    recording_session: RecordingSession, log: list[str]
) -> RecordingSessionManager:
    """The manager that hands out ``recording_session`` and logs its close."""
    return RecordingSessionManager(recording_session, log=log)


@pytest.fixture
def service(logging_session_manager: RecordingSessionManager, log: list[str]) -> PostCommitService:
    return PostCommitService(logging_session_manager, log)


@pytest.fixture
def outer_service(logging_session_manager: RecordingSessionManager, log: list[str]) -> OuterService:
    return OuterService(logging_session_manager, log)


@pytest.fixture
def mixed_dependency_service(
    logging_session_manager: RecordingSessionManager, log: list[str]
) -> ServiceWithMixedDependencies:
    """A service whose attributes mix a destination, a plain object and a plain value."""
    return ServiceWithMixedDependencies(logging_session_manager, log)


@pytest.fixture
def repository_owner(
    mock_session_manager: MockSessionManager, dummy_model: type, ephemeral_cursor_codec: CursorCodec
) -> RepositoryWithTransactionalMethod:
    return RepositoryWithTransactionalMethod(
        session_manager=cast(SessionManager, mock_session_manager),
        model=dummy_model,
        cursor_codec=ephemeral_cursor_codec,
    )


@pytest.fixture
def nested_service(mock_session_manager: MockSessionManager) -> NestedService:
    """Service that joins its own transaction."""
    return NestedService(mock_session_manager)


@pytest.fixture
def probing_service(
    mock_session_manager: MockSessionManager, dummy_model: type, ephemeral_cursor_codec: CursorCodec
) -> ServiceProbingItsRepository:
    """Service sharing its session manager with the repository it asks."""
    repository: SQLAlchemyRepository[Any, Any] = SQLAlchemyRepository(
        mock_session_manager, dummy_model, cursor_codec=ephemeral_cursor_codec
    )
    return ServiceProbingItsRepository(mock_session_manager, repository)


@pytest.fixture
def owner_without_session_manager() -> ServiceWithoutSessionManager:
    return ServiceWithoutSessionManager()


@pytest.fixture
async def bulk_session_manager(sqlite_manager_for: SessionManagerFactory) -> SessionManager:
    return await sqlite_manager_for(_Item)


@pytest.fixture
def statements(bulk_session_manager: SessionManager) -> Iterator[list[str]]:
    with SQLiteStatementRecorder().record(bulk_session_manager.engine.sync_engine) as captured:
        yield captured


@pytest.fixture
def transactions(bulk_session_manager: SessionManager) -> Iterator[list[str]]:
    captured: list[str] = []

    def _begin(conn: Any) -> None:
        captured.append("BEGIN")

    def _commit(conn: Any) -> None:
        captured.append("COMMIT")

    sync_engine = bulk_session_manager.engine.sync_engine
    event.listen(sync_engine, "begin", _begin)
    event.listen(sync_engine, "commit", _commit)
    yield captured
    event.remove(sync_engine, "begin", _begin)
    event.remove(sync_engine, "commit", _commit)


@pytest.fixture
def watch_pool() -> Callable[[AsyncEngine], Counter[str]]:
    """Count DBAPI connections opened and closed by an engine."""

    def watch(engine: AsyncEngine) -> Counter[str]:
        counts: Counter[str] = Counter()
        event.listen(engine.sync_engine, "connect", lambda *_: counts.update(("connect",)))
        event.listen(engine.sync_engine, "close", lambda *_: counts.update(("close",)))
        return counts

    return watch


class SecretStoreAt(Protocol):
    def __call__(self, address: str, **store: object) -> ConfigContext: ...


@pytest.fixture
def secret_store_at() -> SecretStoreAt:
    """The default store at ``${secrets:database_url}``, a ``value:`` secret holding *address*."""

    def at(address: str, **store: object) -> ConfigContext:
        return store_context(
            {"backend": "sqlalchemy", "url": "${secrets:database_url}", **store},
            secrets={"database_url": {"value": address}},
        )

    return at


class SQLAlchemyWiringAt(Protocol):
    def __call__(self, url: str, *models: type[BaseModel], **schema: object) -> StoreWiring: ...


@pytest.fixture
async def sqlalchemy_wiring_at() -> AsyncIterator[SQLAlchemyWiringAt]:
    """Build SQLAlchemy wiring and close every manager at teardown."""
    async with AsyncExitStack() as cleanup:

        def wire(url: str, *models: type[BaseModel], **schema: object) -> StoreWiring:
            ctx = store_context({**SQLITE_STORE, "url": url, "schema": schema})
            wiring = build_backend(SQLAlchemyStorePlugin(), ctx, models)
            factory = cast(SQLAlchemyUnitOfWorkFactory, wiring.uow_factory)
            cleanup.push_async_callback(factory._session_manager.close)
            return wiring

        yield wire


ObservedApplicationAt = Callable[
    [type[BaseModel], dict[str, object]], tuple[Application, SessionManager, Counter[str]]
]


@pytest.fixture
async def observed_application_at(
    watch_pool: Callable[[AsyncEngine], Counter[str]],
) -> AsyncIterator[ObservedApplicationAt]:
    managers: list[SessionManager] = []

    def compose(
        model: type[BaseModel], store: dict[str, object]
    ) -> tuple[Application, SessionManager, Counter[str]]:
        application = composition_project(store_context(store)).compose(Serving(model))
        manager = application.kernel.container.resolve(SessionManager)
        managers.append(manager)
        return application, manager, watch_pool(manager.engine)

    yield compose
    for manager in managers:
        await manager.close()


@pytest.fixture(
    params=[
        pytest.param((entry, filename), id=f"{entry}-{pool}")
        for entry in ("running", "check")
        for pool, filename in (("memory", None), ("queued", "file.db"))
    ]
)
def startup_entry(
    request: pytest.FixtureRequest, tmp_path: Path
) -> tuple[str, Callable[[Application], Awaitable[None]]]:
    entry, filename = request.param
    url = (
        str(SQLITE_STORE["url"])
        if filename is None
        else f"sqlite+aiosqlite:///{tmp_path / filename}"
    )

    async def run(application: Application) -> None:
        async with application.running():
            pytest.fail("entered the application")

    return url, Application.check if entry == "check" else run


@pytest.fixture
def item_repository(
    bulk_session_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
) -> SQLAlchemyRepository[_Item, int]:
    return SQLAlchemyRepository(
        session_manager=bulk_session_manager, model=_Item, cursor_codec=ephemeral_cursor_codec
    )


@pytest.fixture
async def asset_repository(
    sqlite_manager_for: SessionManagerFactory, ephemeral_cursor_codec: CursorCodec
) -> SQLAlchemyRepository[_Asset, int]:
    manager = await sqlite_manager_for(_Asset)
    return SQLAlchemyRepository(
        session_manager=manager,
        model=_Asset,
        cursor_codec=ephemeral_cursor_codec,
    )


@pytest.fixture
async def seat_session_manager(sqlite_manager_for: SessionManagerFactory) -> SessionManager:
    return await sqlite_manager_for(_Seat)


@pytest.fixture
def seat_repository(
    seat_session_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
) -> SQLAlchemyRepository[_Seat, int]:
    return SQLAlchemyRepository(
        session_manager=seat_session_manager, model=_Seat, cursor_codec=ephemeral_cursor_codec
    )


@pytest.fixture
async def offset_session_manager(sqlite_manager_for: SessionManagerFactory) -> SessionManager:
    return await sqlite_manager_for(_OffsetRow)


@pytest.fixture
async def offset_repository(
    offset_session_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
) -> SQLAlchemyRepository[_OffsetRow, int]:
    repo: SQLAlchemyRepository[_OffsetRow, int] = SQLAlchemyRepository(
        session_manager=offset_session_manager,
        model=_OffsetRow,
        cursor_codec=ephemeral_cursor_codec,
    )
    await repo.create_many([_CreateRow(rank=rank) for rank in _RANKS])
    return repo


@pytest.fixture
async def rows(
    sqlite_manager_for: SessionManagerFactory, ephemeral_cursor_codec: CursorCodec
) -> SQLAlchemyRepository[_Row, int]:
    manager = await sqlite_manager_for(_Row)
    return SQLAlchemyRepository(manager, _Row, cursor_codec=ephemeral_cursor_codec)


@pytest.fixture
def badge_repository(
    session_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
) -> SQLAlchemyRepository[_Badge, int]:
    return SQLAlchemyRepository(
        session_manager=session_manager,
        model=_Badge,
        cursor_codec=ephemeral_cursor_codec,
    )


@pytest.fixture
def stores(session_manager_at: SessionManagerAt) -> _Stores:
    return make(_Stores, default=session_manager_at(), audit=session_manager_at(store=AUDIT))


@pytest.fixture
async def audit_rows(stores: _Stores, ephemeral_cursor_codec: CursorCodec) -> _AuditRows:
    return await _AuditRows.over(stores.audit, ephemeral_cursor_codec)


@pytest.fixture
def audit_execution(
    request: pytest.FixtureRequest, stores: _Stores
) -> AbstractAsyncContextManager[object]:
    return {
        "outside": nullcontext,
        "read_only": stores.read_only_execution,
        "joined": stores.joined_execution,
    }[request.param]()


@pytest.fixture
async def typed_session_manager(sqlite_manager_for: SessionManagerFactory) -> SessionManager:
    compile_all(_Customer, _Ticket, _Tag, _Case, _Swatch, _Mark, _Slot, _TypedBadge, _Pass)
    return await sqlite_manager_for(_Doc)


LookupValue = Callable[[SQLAlchemyRepository[Any, int], str, object], Awaitable[object]]


@pytest.fixture
def filter_compiler_for() -> Callable[[type[BaseModel]], FilterCompiler]:
    def build(model: type[BaseModel]) -> FilterCompiler:
        compilation = SqlCompilation.for_metadata(get_metadata())
        compilation.compile_all(model)
        sa_model = compilation.sa_model(model)
        assert sa_model is not None
        return FilterCompiler(sa_model, frozenset())

    return build


@pytest.fixture
def typed_repository_for(
    typed_session_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
) -> TypedRepositoryFor:
    def build(model: type[RepositoryModel]) -> SQLAlchemyRepository[RepositoryModel, int]:
        return SQLAlchemyRepository(
            session_manager=typed_session_manager, model=model, cursor_codec=ephemeral_cursor_codec
        )

    return build


@pytest.fixture(
    params=["get_by", "exists_by", "list_paginated"], ids=["get_by", "exists_by", "list_paginated"]
)
def lookup_value(request: pytest.FixtureRequest) -> LookupValue:
    async def lookup(repo: SQLAlchemyRepository[Any, int], field: str, value: object) -> object:
        if request.param == "get_by":
            return await repo.get_by(field, value)
        if request.param == "exists_by":
            return await repo.exists_by(field, value)
        page = await repo.list_paginated(
            make(PageParams, page=1, limit=10), make(FilterParams, filters={field: value})
        )
        return page.items

    return lookup


PoolManagerAt = Callable[[dict[str, Any]], SessionManager]
PoolSettings = Callable[[SessionManager], tuple[Any, ...]]


class _PoolRow(LoomStruct):
    id: int


@pytest.fixture
def pool_settings() -> PoolSettings:
    def read(manager: SessionManager) -> tuple[Any, ...]:
        pool: Any = manager.engine.sync_engine.pool
        return (pool.size(), pool._max_overflow, pool.timeout(), pool._recycle, pool._pre_ping)  # noqa: SLF001

    return read


@pytest.fixture
def api_manager() -> PoolManagerAt:
    def build(database: dict[str, Any]) -> SessionManager:
        ctx = ConfigContext.from_dict(
            {
                "stores": {
                    "default": {"backend": "sqlalchemy", **database},
                    "settings": {"cursors": {"signing": "ephemeral"}},
                },
            }
        )
        wiring = build_backend(cast(StorePlugin, SQLAlchemyStorePlugin()), ctx, (), SERVER_PROFILE)
        factory: Any = wiring.uow_factory
        return factory._session_manager

    return build


@pytest.fixture
def worker_manager() -> PoolManagerAt:
    def build(database: dict[str, Any]) -> SessionManager:
        pytest.importorskip("celery")
        runtime = pytest.importorskip("loom.celery.runtime").CeleryRuntime()
        celery = {"broker_url": "memory://", "result_backend": "cache+memory://"}
        project = composition_project(
            ConfigContext.from_dict(
                {"stores": {"default": {"backend": "sqlalchemy", **database}}, "celery": celery}
            ),
            app=make(AppConfig, name="worker"),
        )
        factory: Any = ExecutorCommits.of(project.compose(runtime)).uow_factory()
        return factory._session_manager

    return build


@pytest.fixture
def streaming_manager() -> PoolManagerAt:
    def build(database: dict[str, Any]) -> SessionManager:
        ctx = ConfigContext.from_dict(
            {
                "stores": {"warehouse": {"backend": "sqlalchemy", **database}},
                "streaming": {"sinks": {"orders_sink": {"store": "warehouse"}}},
            }
        )
        node = IntoTable(payload=_PoolRow, table="orders", name="orders_sink")
        resolved = TableSinkConfigs(ctx, catalog_of(ctx)).sqlalchemy_of(node)
        return SessionManager.build(resolved.database, STREAMING_PROFILE, database=DEFAULT_STORE)

    return build


# ---------------------------------------------------------------------------
# Encrypted columns
# ---------------------------------------------------------------------------

_IBAN = "ES9121000418450200051332"
_OTHER_IBAN = "DE89370400440532013000"
_FIELD_KEY = base64.b64encode(bytes(range(32))).decode()


@pytest.fixture
def iban() -> str:
    return _IBAN


@pytest.fixture
def field_cipher() -> FieldCipher:
    return FieldCipher(keys={"k1": bytes(range(32))}, current_key_id="k1")


class EncryptedStoreAt(Protocol):
    def __call__(
        self, url: str, *, encryption: bool = True, granted: bool = True
    ) -> ConfigContext: ...


@pytest.fixture
def encrypted_store_at() -> EncryptedStoreAt:
    """The default store at *url*, read by the service ``api``.

    ``encryption`` declares its ``stores.settings.encryption`` section, and
    ``granted`` lists the secret of its key among those the service opens.
    """

    def at(url: str, *, encryption: bool = True, granted: bool = True) -> ConfigContext:
        settings: dict[str, object] = {"cursors": {"signing": "ephemeral"}}
        if encryption:
            settings["encryption"] = {
                "current_key_id": "k1",
                "keys": {"k1": "${secrets:field_key}"},
            }
        context = store_context(
            stores={"default": {**SQLITE_STORE, "url": url}, "settings": settings},
            secrets={"field_key": {"value": _FIELD_KEY}},
            services={"api": {"secrets": ["field_key"] if granted else []}},
        )
        return context.serving("api")

    return at


@dataclass(frozen=True)
class EncryptedInvoices:
    """A running application serving invoices and their payees."""

    repository: SQLAlchemyRepository[_Invoice, int]
    manager: SessionManager

    async def stored(self, column: str) -> list[Any]:
        """What the database holds in *column* of the invoices, in id order."""
        async with self.manager.engine.connect() as connection:
            rows = await connection.execute(text(f"SELECT {column} FROM enc_invoices ORDER BY id"))
            return list(rows.scalars())

    async def run_sql(self, statement: str) -> None:
        async with self.manager.engine.begin() as connection:
            await connection.execute(text(statement))


@pytest.fixture
async def invoices(
    encrypted_store_at: EncryptedStoreAt, tmp_path: Path
) -> AsyncIterator[EncryptedInvoices]:
    context = encrypted_store_at(f"sqlite+aiosqlite:///{tmp_path / 'encrypted.db'}")
    application = composition_project(context).compose(Serving(_Payee, _Invoice))
    async with application.running() as running:
        yield make(
            EncryptedInvoices,
            repository=running.repositories[_Invoice],
            manager=running.kernel.container.resolve(SessionManager),
        )


@pytest.fixture
async def invoice_client(invoices: EncryptedInvoices) -> AsyncIterator[httpx.AsyncClient]:
    """An HTTP client of the generated ``GET /invoices/{id}`` over the stored invoices."""
    harness = HttpTestHarness()
    harness.inject_repo(_Invoice, invoices.repository)
    served = harness.build_app(interfaces=[_InvoiceApi]).app
    transport = httpx.ASGITransport(app=served)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


ForbiddenQuery = Callable[[SQLAlchemyRepository[_Invoice, int]], Awaitable[object]]


class InvoiceQuery:
    """Repository queries over one field."""

    @staticmethod
    def filtering(field: str, op: FilterOp, value: object) -> ForbiddenQuery:
        query = QuerySpec(filters=FilterGroup(filters=(FilterSpec(field, op, value),)))
        return lambda repository: repository.list_with_query(query)

    @staticmethod
    def sorting(field: str, direction: str) -> ForbiddenQuery:
        query = QuerySpec(sort=(make(SortSpec, field=field, direction=direction),))
        return lambda repository: repository.list_with_query(query)


@pytest.fixture(
    params=[
        pytest.param(lambda repository: repository.get_by("iban", _IBAN), id="get_by"),
        pytest.param(lambda repository: repository.exists_by("iban", _IBAN), id="exists_by"),
        pytest.param(InvoiceQuery.filtering("iban", FilterOp.EQ, _IBAN), id="eq"),
        pytest.param(InvoiceQuery.filtering("iban", FilterOp.IN, [_IBAN]), id="in"),
        pytest.param(InvoiceQuery.filtering("iban", FilterOp.LIKE, "ES%"), id="like"),
        pytest.param(
            InvoiceQuery.filtering("payee.tax_id", FilterOp.EQ, "B1"), id="eq_through_relation"
        ),
        pytest.param(InvoiceQuery.sorting("iban", "ASC"), id="sort_asc"),
        pytest.param(InvoiceQuery.sorting("iban", "DESC"), id="sort_desc"),
        pytest.param(InvoiceQuery.sorting("payee.tax_id", "ASC"), id="sort_through_relation"),
    ]
)
def forbidden_query(request: pytest.FixtureRequest) -> ForbiddenQuery:
    return cast(ForbiddenQuery, request.param)


RefusedValue = tuple[RaisedChain, str]


@pytest.fixture(
    params=[
        pytest.param((False, _IBAN, "has no cipher; configure stores"), id="no_cipher"),
        pytest.param((True, _IBAN.encode(), "takes text only"), id="not_text"),
        pytest.param((True, _IBAN + "\ud800", "takes text that UTF-8 can encode"), id="not_utf8"),
    ]
)
def refused_value(
    request: pytest.FixtureRequest, sqlite_engine: Engine, field_cipher: FieldCipher
) -> RefusedValue:
    """What inserting one unsealable IBAN raised, and the reason it must give."""
    has_cipher, value, reason = request.param
    metadata = MetaData(info={CIPHER_KEY: {True: field_cipher, False: None}[has_cipher]})
    compile_all(_Payee, _Invoice, metadata=metadata)
    metadata.create_all(sqlite_engine)
    with sqlite_engine.begin() as connection, pytest.raises(Exception) as raised:
        connection.execute(insert(metadata.tables["enc_invoices"]), {"iban": value})
    return RaisedChain(raised.value), reason


@pytest.fixture
def unreadable_rows(sqlite_engine: Engine) -> Callable[[], object]:
    """Read a stored row through a table compiled without a cipher."""
    metadata = MetaData()
    compile_all(_Payee, _Invoice, metadata=metadata)
    metadata.create_all(sqlite_engine)
    with sqlite_engine.begin() as connection:
        connection.execute(text("INSERT INTO enc_invoices (iban) VALUES (x'01')"))

    def read() -> object:
        with sqlite_engine.connect() as connection:
            return connection.execute(select(metadata.tables["enc_invoices"].c.iban)).all()

    return read
