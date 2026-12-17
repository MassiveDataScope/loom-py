from __future__ import annotations

import logging
from collections.abc import AsyncGenerator, Callable, Coroutine, Mapping
from contextlib import asynccontextmanager
from typing import Any, cast

from sqlalchemy import MetaData, event
from sqlalchemy.engine import URL, make_url
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session
from sqlalchemy.pool import Pool, QueuePool

from loom.core.concurrency import run_to_completion
from loom.core.di.container import LoomContainer
from loom.core.errors import InvalidValue
from loom.core.identity import IdentityContext
from loom.core.stores.catalog import StoreKey, store_binding
from loom.core.stores.database import DatabaseConfig
from loom.core.stores.event import StoresKey
from loom.core.stores.profile import PoolMetricsSink, RuntimeProfile
from loom.core.stores.uow.coordinator import ROLLBACK_TIMEOUT_S
from loom.core.stores.uow.scope import InvocationScope
from loom.core.tracing import get_trace_id
from loom.stores.sqlalchemy._pool_metrics import instrumented_pool_class
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.integrity import translate_integrity_errors
from loom.stores.sqlalchemy.schema import SqlCompilation, get_metadata
from loom.stores.sqlalchemy.session_settings import (
    SessionSettings,
    install_session_settings,
)

_log = logging.getLogger(__name__)


class SessionManager:
    """Async SQLAlchemy session manager with pooling support."""

    def __init__(
        self,
        config: DatabaseConfig,
        *,
        pool_pre_ping: bool = True,
        pool_size: int | None = 10,
        max_overflow: int | None = 20,
        pool_timeout: int | None = 30,
        pool_recycle: int | None = 1800,
        inject_trace_id: bool = True,
        session_settings: SessionSettings | None = None,
        metadata: MetaData | None = None,
        store: StoreKey,
        **engine_kwargs: object,
    ) -> None:
        """Create a session manager backed by an async SQLAlchemy engine.

        Args:
            config: The store section the engine is created from
                (:meth:`~loom.stores.sqlalchemy.engine.StoreEngine.create`).
            pool_pre_ping: Test connections before checkout to detect stale ones.
            pool_size: Number of permanent connections in the pool.
            max_overflow: Maximum additional connections beyond ``pool_size``.
            pool_timeout: Seconds to wait before raising on pool exhaustion.
            pool_recycle: Seconds after which a connection is recycled.
            inject_trace_id: When ``True``, prefixes every SQL statement with a
                ``/* trace_id=<id> */`` comment when a trace identifier is active
                in the current async context.  Visible in database slow-query logs
                and ``pg_stat_activity``.  Defaults to ``True``.
            session_settings: When given, a callable that returns the settings for
                the transaction about to start, or ``None`` to apply none. Each
                outer transaction then begins with one ``SELECT`` that calls
                ``set_config(key, value, true)`` once per entry, with keys and
                values bound as parameters. The settings are local to the
                transaction, so the connection returns to the pool clean. Postgres
                only; when ``None``, the manager behaves exactly as it does
                without this option.
            metadata: The metadata the models of this manager's store are
                compiled into, where its repositories look them up; ``None``
                takes the shared metadata that
                :func:`~loom.stores.sqlalchemy.schema.compile_all` fills
                by default.
            store: Key of the store this manager serves, which errors name.
            **engine_kwargs: Further ``create_async_engine`` keywords.

        Raises:
            InvalidValue: If ``session_settings`` is given and *config* does not
                name a Postgres URL.
            TypeError: As :meth:`~loom.stores.sqlalchemy.engine.StoreEngine.create`,
                when *engine_kwargs* names a keyword *config* decides.
        """
        if session_settings is not None:
            backend = make_url(str(config.url)).get_backend_name()
            if backend != "postgresql":
                raise InvalidValue("session_settings requires a postgresql URL")
        engine_config: dict[str, object] = {
            "pool_pre_ping": pool_pre_ping,
            **engine_kwargs,
        }
        if pool_size is not None:
            engine_config["pool_size"] = pool_size
        if max_overflow is not None:
            engine_config["max_overflow"] = max_overflow
        if pool_timeout is not None:
            engine_config["pool_timeout"] = pool_timeout
        if pool_recycle is not None:
            engine_config["pool_recycle"] = pool_recycle
        self._engine = StoreEngine(config).create(**engine_config)
        self._session_settings = session_settings
        self._metadata = metadata if metadata is not None else get_metadata()
        self.store = store
        session_class = type("LoomSession", (Session,), {})
        event.listen(session_class, "after_begin", _refuse_an_expired_caller)
        if session_settings is not None:
            install_session_settings(session_class, session_settings)
        self._session_factory = async_sessionmaker(
            bind=self._engine,
            class_=AsyncSession,
            expire_on_commit=False,
            sync_session_class=session_class,
        )
        if inject_trace_id:
            self._inject_trace_ids()
        _log.info(
            SqlalchemyEvent.SESSION_MANAGER_INITIALIZED,
            extra={
                SqlalchemyKey.BACKEND: self._engine.url.get_backend_name(),
                SqlalchemyKey.DRIVER: self._engine.url.get_driver_name(),
                SqlalchemyKey.INJECT_TRACE_ID: inject_trace_id,
                SqlalchemyKey.HAS_SESSION_SETTINGS: session_settings is not None,
            },
        )

    def _inject_trace_ids(self) -> None:
        """Prefix every statement with ``/* trace_id=<id> */`` while a trace is active.

        The ``before_cursor_execute`` listener is attached to the underlying
        sync engine so it fires for every SQL statement executed through the
        async engine.
        """

        @event.listens_for(self._engine.sync_engine, "before_cursor_execute", retval=True)
        def _inject(
            conn: Any,
            cursor: Any,
            statement: str,
            parameters: Any,
            context: Any,
            executemany: bool,
        ) -> tuple[str, Any]:
            tid = get_trace_id()
            if tid:
                statement = f"/* trace_id={tid} */ " + statement
            return statement, parameters

    def register(self, container: LoomContainer) -> None:
        """Register this manager as the session manager of its store."""
        container.register_instance(store_binding(SessionManager, self.store), self)

    @property
    def target(self) -> str:
        """The database this manager connects to, without credentials or query options."""
        return bare_url(self._engine.url)

    @property
    def has_session_settings(self) -> bool:
        """Whether every transaction of this manager starts with the product's settings."""
        return self._session_settings is not None

    @property
    def metadata(self) -> MetaData:
        """The metadata this store's models are compiled into."""
        return self._metadata

    @property
    def compilation(self) -> SqlCompilation:
        """The compiled models of this store, held in :attr:`metadata`."""
        return SqlCompilation.for_metadata(self._metadata)

    def current_settings(self) -> Mapping[str, str]:
        """The settings a transaction opened now would start with; empty without a provider."""
        if self._session_settings is None:
            return {}
        return self._session_settings() or {}

    @property
    def active_session(self) -> AsyncSession | None:
        """The session this store's unit of work holds in the current invocation, if any.

        The read of a store's session for code that must only run inside the
        invocation's transaction; raw SQL takes :meth:`operation_session`,
        and repositories reach the same session through :meth:`joined_session`,
        with their write intent.
        Like ``request.user``, its value depends on the context it is read
        from: ``None`` outside an invocation, or when this store is not
        enlisted in it, where :meth:`session` opens a session of its own.

        Raises:
            ScopeOwnershipError: Read from a task other than the one that owns
                the invocation (a ``gather`` child, a task that outlives its
                use case), from a thread, or once the invocation has ended,
                while this store is enlisted.
            ForeignSessionError: When this store is enlisted with another
                session manager's unit of work.
        """
        return self.joined_session(write=False)

    def joined_session(self, *, write: bool) -> AsyncSession | None:
        """The session a repository of this manager joins for one operation, if any.

        :attr:`active_session` with the operation's write intent, which the
        invocation scope records for the commit order and checks; for
        repositories. Raw SQL takes :meth:`operation_session`.

        Args:
            write: Whether the operation writes.

        Raises:
            ScopeOwnershipError: See :attr:`active_session`; a write is also
                refused outside the owning task when the store is not enlisted.
            ForeignSessionError: See :attr:`active_session`.
            UndeclaredStoreWrite: When a write targets a store the running
                execution did not declare.
        """
        return cast(
            "AsyncSession | None", InvocationScope.find_handle(self.store, self, write=write)
        )

    @asynccontextmanager
    async def operation_session(self, *, write: bool) -> AsyncGenerator[AsyncSession]:
        """Yield the session one operation of this store runs in, as a repository's does.

        When the store is enlisted in the invocation, the invocation's session
        (:meth:`joined_session`), left to the invocation to commit or roll back.
        Otherwise a transaction of its own (:meth:`session`), committed only
        when a ``write=True`` block succeeds and rolled back in every other
        case. So a ``write=False`` block that writes persists nothing only
        where the store is not enlisted (a read-only execution, or no
        invocation); in an enlisted store it runs unrecorded in the
        invocation's transaction and commits with it. Declare writes as
        ``write=True``.

        Args:
            write: Whether the block writes; checked and recorded for the
                commit order like a repository's write.

        Yields:
            The session to run the operation's statements in.

        Raises:
            ScopeOwnershipError: See :meth:`joined_session`.
            ForeignSessionError: See :meth:`joined_session`.
            UndeclaredStoreWrite: See :meth:`joined_session`; raised before
                the block runs.
            Conflict: In place of an ``IntegrityError`` for a foreign-key,
                unique, not-null or check violation raised in the block or at
                its commit, before the rollback is logged
                (:func:`~loom.stores.sqlalchemy.integrity.translate_integrity_errors`).
            SystemError: In place of an ``IntegrityError`` for any other
                violation, likewise.

        Example::

            async with session_manager.operation_session(write=False) as session:
                rows = (await session.execute(text("SELECT ..."))).all()
        """
        joined = self.joined_session(write=write)
        if joined is not None:
            async with translate_integrity_errors():
                yield joined
            return
        async with self.session() as session:
            try:
                async with translate_integrity_errors():
                    yield session
                    if write:
                        await session.commit()
            except Exception as exc:
                _log.error(
                    SqlalchemyEvent.OPERATION_SESSION_ROLLED_BACK,
                    extra={StoresKey.STORE: self.store},
                    exc_info=exc,
                )
                raise

    @asynccontextmanager
    async def session(
        self, *, close: Callable[[AsyncSession], Coroutine[Any, Any, None]] | None = None
    ) -> AsyncGenerator[AsyncSession]:
        """Yield a scoped async session that is automatically closed on exit.

        Outside the invocation's transaction: a session begun while the
        execution holds an elevation keeps that flag until its own
        transaction ends, even after the execution's frame closes.

        Args:
            close: The unit of work's session cleanup when it owns the transaction.

        Yields:
            An ``AsyncSession`` bound to the managed engine.
        """
        session = self._session_factory()
        _log.debug(SqlalchemyEvent.SESSION_OPENED)
        error: BaseException | None = None
        try:
            yield session
        except BaseException as exc:
            error = exc
            raise
        finally:
            cleanup = session.close() if close is None else close(session)
            try:
                await run_to_completion(cleanup, timeout=ROLLBACK_TIMEOUT_S)
            except TimeoutError as exc:
                if error is None:
                    raise
                error.add_note(f"Closing the SQLAlchemy session failed: {exc!r}")
            else:
                _log.debug(SqlalchemyEvent.SESSION_CLOSED)

    async def close(self) -> None:
        """Close the engine and release all pooled connections."""
        await self._engine.dispose()
        _log.info(SqlalchemyEvent.SESSION_MANAGER_CLOSED)

    async def release_queued(self) -> None:
        """Dispose a queued pool, so a prefork parent forks with no connection."""
        if isinstance(self.engine.sync_engine.pool, QueuePool):
            await self.close()

    @asynccontextmanager
    async def startup_check(self) -> AsyncGenerator[AsyncEngine]:
        """Lend the engine to a check before the store's lifespan.

        A passed check empties a queued pool and preserves an in-memory SQLite
        database. A failed check waits for disposal and propagates the original
        failure. A disposal error is attached to it as a note; a cancellation
        that arrives during disposal propagates once disposal ends.
        """
        try:
            yield self._engine
        except BaseException as error:
            try:
                await run_to_completion(self.close(), timeout=ROLLBACK_TIMEOUT_S)
            except Exception as failure:
                error.add_note(f"also failed to close: {failure!r}")
            raise
        await self.release_queued()

    @asynccontextmanager
    async def lifespan(self) -> AsyncGenerator[None]:
        """Open nothing up front and release the engine on the way out.

        Schema checks belong to the store's startup. The compiled models stay:
        they belong to the store's metadata.
        """
        try:
            yield
        finally:
            await self.close()

    @property
    def engine(self) -> AsyncEngine:
        """The underlying async SQLAlchemy engine."""
        return self._engine

    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession]:
        """The configured async session factory bound to the engine."""
        return self._session_factory

    @classmethod
    def build(
        cls,
        config: DatabaseConfig,
        profile: RuntimeProfile,
        *,
        pool_metrics: PoolMetricsSink | None = None,
        database: StoreKey,
        **manager_kwargs: Any,
    ) -> SessionManager:
        """Build the session manager of a relational store section for one entry point.

        The single constructor every runtime entry point uses: each pool key the
        section declares wins, the rest come from *profile*. A dialect whose
        default pool holds no queue (in-memory SQLite) takes neither size, overflow
        nor timeout, so a profile never breaks a test or a local run.

        Args:
            config: The decoded store section.
            profile: Defaults of the entry point building the engine.
            pool_metrics: Receiver of pool measurements; ``None`` keeps the
                dialect's pool class untouched.
            database: Key of the store: labels the pool measurements and names
                the store in errors.
            **manager_kwargs: Further :class:`SessionManager` options
                (``session_settings``, ``inject_trace_id``, engine keywords).

        Returns:
            A session manager whose engine has not opened any connection yet.
        """
        pool = config.pool.resolve(profile)
        pool_class = manager_kwargs.get("poolclass") or _default_pool_class(str(config.url))
        queued = issubclass(pool_class, QueuePool)
        if not queued:
            _log.debug(SqlalchemyEvent.POOL_SIZING_OMITTED)
        instrumented = pool_metrics is not None and queued
        if instrumented:
            manager_kwargs["poolclass"] = instrumented_pool_class(
                pool_class, cast(PoolMetricsSink, pool_metrics), database
            )
        manager = cls(
            config,
            pool_pre_ping=pool.pre_ping,
            pool_size=pool.size if queued else None,
            max_overflow=pool.max_overflow if queued else None,
            pool_timeout=pool.timeout_s if queued else None,
            pool_recycle=pool.recycle_s,
            store=database,
            **manager_kwargs,
        )
        if instrumented:
            cast(PoolMetricsSink, pool_metrics).register_engine(
                manager.engine.sync_engine, database
            )
        return manager


def bare_url(url: URL) -> str:
    """Render ``url`` as driver, host, port and database only: no credentials, no query."""
    return URL.create(
        url.drivername, host=url.host, port=url.port, database=url.database
    ).render_as_string()


def _default_pool_class(url: str) -> type[Pool]:
    parsed = make_url(url)
    dialect = cast("type[DefaultDialect]", parsed.get_dialect())
    return dialect.get_pool_class(parsed)


def _refuse_an_expired_caller(_session: Session, transaction: Any, _connection: Any) -> None:
    """Refuse an outer SQLAlchemy transaction begun as a caller past its delegation.

    The SQLAlchemy ``after_begin`` listener of every loom session; a
    savepoint is not checked.

    Raises:
        DelegationExpired: When the caller acting is past its deadline.
    """
    if transaction.nested:
        return
    IdentityContext.current().refuse_expired()
