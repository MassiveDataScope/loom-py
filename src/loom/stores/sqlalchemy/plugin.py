"""The ``sqlalchemy`` store backend."""

from __future__ import annotations

import functools
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, ClassVar, Final

from sqlalchemy import MetaData, Time, inspect, make_url, text
from sqlalchemy.ext.asyncio import AsyncConnection
from sqlalchemy.pool import QueuePool

from loom.core.config import ConfigContext, ConfigError
from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel
from loom.core.model.scoped import ScopedTables
from loom.core.stores.catalog import (
    SQLALCHEMY_BACKEND,
    StoreCapabilities,
    StoreKey,
    StoreSpec,
)
from loom.core.stores.database import (
    EXTERNAL,
    DatabaseConfig,
    SchemaConfig,
    require_schema_key,
)
from loom.core.stores.event import StoresKey
from loom.core.stores.plugin import StoreWiring, no_model_preparation
from loom.core.stores.profile import StorePluginContext
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.registry import (
    build_sqlalchemy_repository_registration_module,
    register_session_manager,
)
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.rls.elevate import SQLAlchemyStoreElevation
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS, GuardRevisions
from loom.stores.sqlalchemy.rls.integrity import (
    _LANDING,
    AUDIT_HORIZON_WARNING_MONTHS,
    OWNER_TRIGGER,
    AuditLog,
    GuardCatalog,
    Problem,
)
from loom.stores.sqlalchemy.rls.provider import DeferredScopedSettings, install_pool_reset
from loom.stores.sqlalchemy.schema import (
    audited_tables,
    compile_all,
    configured_naming_convention,
    scoped_tables,
)
from loom.stores.sqlalchemy.scoped_ddl import POSTGRES_DIALECT, check_dialect
from loom.stores.sqlalchemy.session_manager import SessionManager, build_session_manager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory

_logger = logging.getLogger(__name__)


PROBE: Final = "SELECT 1"
PRIVILEGED_ROLE: Final = (
    "SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user"
)
SCOPED_ON_SEARCH_PATH: Final = (
    "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = ANY (current_schemas(false)) AND c.relkind IN ('r', 'p') "
    "AND (c.relrowsecurity OR EXISTS (SELECT 1 FROM pg_trigger t "
    "WHERE t.tgrelid = c.oid AND t.tgname = :owner_trigger))"
)
"""Tables on the connection's search path that row-level security or loom's guard protects."""
_PROBE: Final = text(PROBE)
_PRIVILEGED_ROLE: Final = text(PRIVILEGED_ROLE)
_SCOPED_ON_SEARCH_PATH: Final = text(SCOPED_ON_SEARCH_PATH)


@dataclass(frozen=True)
class _Store:
    """One SQLAlchemy store, as its startup checks and its model preparation see it.

    Args:
        key: The store's name, for log records.
        path: Dotted path of the store's section, for error messages.
        schema: The store's ``schema`` section.
        session_manager: Its engine, and the metadata its models compile into.
    """

    key: StoreKey
    path: str
    schema: SchemaConfig
    session_manager: SessionManager


class SQLAlchemyStorePlugin:
    """Backend for ``stores.<name>.backend: sqlalchemy``.

    Reads the section of the store the host hands it (``context.store``) and
    ``stores.settings.cursors``, opens one engine shared by the unit of work and
    every repository of that store, compiles its models into a metadata of its
    own, creates their tables at startup and disposes the engine at shutdown.
    Built connection-only, its startup probes the connection instead.
    """

    name: ClassVar[str] = SQLALCHEMY_BACKEND
    repository_type: ClassVar[type[Any] | None] = SQLAlchemyRepository

    def capabilities(self, spec: StoreSpec) -> StoreCapabilities:
        """Describe SQLAlchemy: models and rollback, whatever *spec* says."""
        del spec
        return StoreCapabilities(can_serve_models=True, is_transactional=True)

    def build(
        self,
        ctx: ConfigContext,
        models: Sequence[type[BaseModel]],
        context: StorePluginContext,
    ) -> StoreWiring:
        """Build the SQLAlchemy wiring of the store ``context.store`` for the discovered models.

        Args:
            ctx: Configuration context holding the ``stores.settings.cursors`` section.
            models: Models whose repositories the DI module registers.
            context: Entry-point pool defaults, the optional pool-metrics
                receiver, the catalog and the store to serve.

        Returns:
            The SQLAlchemy wiring.

        With ``context.connection_only`` no repository is served; see
        :class:`~loom.core.stores.StorePluginContext`.

        Raises:
            ConfigError: When the store's section is missing, names another
                backend or is invalid, or repositories are served and
                ``stores.settings.cursors`` cannot build a cursor codec.
        """
        spec = context.catalog.served_by(self.name, context.store)
        db_cfg = spec.decode(DatabaseConfig)
        postgres = make_url(str(db_cfg.url)).get_backend_name() == POSTGRES_DIALECT
        settings = (
            DeferredScopedSettings(db_cfg.schema.scopes or {}, path=spec.path)
            if db_cfg.schema.mode == EXTERNAL and postgres
            else None
        )
        module: Callable[[LoomContainer], None]
        prepare: Callable[[Sequence[type[BaseModel]]], None]
        check: Callable[[_Store], Awaitable[None]]
        elevation: SQLAlchemyStoreElevation | None = None
        if context.connection_only:
            session_manager = _open_session_manager(db_cfg, context, spec.key, settings, None)
            module = functools.partial(register_session_manager, session_manager=session_manager)
            prepare = no_model_preparation
            check = _probe_connection
        else:
            metadata = MetaData(
                naming_convention=configured_naming_convention(
                    db_cfg.schema.naming_convention, path=spec.path
                )
            )
            cursor_codec = context.cursor_codec
            session_manager = _open_session_manager(db_cfg, context, spec.key, settings, metadata)
            module = build_sqlalchemy_repository_registration_module(
                session_manager, models, cursor_codec=cursor_codec
            )
            prepare = functools.partial(
                _prepare_models,
                store=spec.key,
                metadata=session_manager.metadata,
                settings=settings,
            )
            check = _run_startup_checks
            if settings is not None:
                elevation = SQLAlchemyStoreElevation(session_manager)
        store = _Store(
            key=spec.key, path=spec.path, schema=db_cfg.schema, session_manager=session_manager
        )
        return StoreWiring(
            uow_factory=SQLAlchemyUnitOfWorkFactory(session_manager),
            repo_registration_module=module,
            lifespan_init=lambda: _lifespan(session_manager),
            prepare_models=prepare,
            startup_checks=functools.partial(check, store),
            readiness=lambda: _readiness(session_manager),
            elevation=elevation,
        )


def _open_session_manager(
    db_cfg: DatabaseConfig,
    context: StorePluginContext,
    database: StoreKey,
    settings: DeferredScopedSettings | None,
    metadata: MetaData | None,
) -> SessionManager:
    """Build the store's session manager, resetting pooled connections when RLS settings apply."""
    session_manager = build_session_manager(
        db_cfg,
        context.profile,
        pool_metrics=context.pool_metrics,
        database=database,
        session_settings=settings,
        metadata=metadata,
    )
    if settings is not None:
        install_pool_reset(session_manager.engine)
    return session_manager


def _prepare_models(
    models: Sequence[type[BaseModel]],
    *,
    store: StoreKey,
    metadata: MetaData,
    settings: DeferredScopedSettings | None,
) -> None:
    """Compile the discovered models into the store's metadata and bind row-level security.

    The database is not contacted. A later ``startup_checks`` is what creates
    or verifies the schema, from the scoped tables this compilation captured.
    """
    if not models:
        _logger.warning(SqlalchemyEvent.NO_MODELS_DISCOVERED, extra={StoresKey.STORE: store})
    compile_all(*models, metadata=metadata)
    if settings is None:
        return
    settings.attach(scoped_tables(metadata))


async def _readiness(session_manager: SessionManager) -> bool:
    """Probe the database with ``SELECT 1``.

    Any failure is logged with its traceback and reported as not ready: the
    probe exists to be answered, never to raise.
    """
    try:
        async with session_manager.session() as session:
            await session.execute(_PROBE)
    except Exception:
        _logger.warning(SqlalchemyEvent.READINESS_PROBE_FAILED, exc_info=True)
        return False
    return True


def startup_checks(
    config: SchemaConfig,
    dialect: str,
    scoped: ScopedTables,
    *,
    has_session_settings: bool,
    path: str,
) -> tuple[str, ...]:
    """Decide what startup may do; return the scoped tables left unprotected on purpose.

    Args:
        config: The store's ``schema`` section.
        dialect: The engine's dialect name.
        scoped: The scoped tables compiled for the store.
        has_session_settings: Whether the store's sessions carry the scoped settings.
        path: Dotted path of the store's section, which the messages name.

    Raises:
        ConfigError: When ``create_all`` would run with the application's session
            settings, when scoped tables exist on a non-Postgres dialect without
            the opt-out, or when ``create_all`` meets scoped tables on Postgres.
    """
    allow = config.allow_unprotected_dialect
    if config.mode == EXTERNAL:
        return check_dialect(dialect, scoped, allow_unprotected=allow, path=path)
    if has_session_settings:
        raise ConfigError(
            "the schema is never created with the application's session settings; "
            f"use {path}.schema.mode: external and create_schema(migrator_url, schema)"
        )
    unprotected = check_dialect(dialect, scoped, allow_unprotected=allow, path=path)
    if dialect == POSTGRES_DIALECT:
        _refuse_unprotected(scoped.names, path)
    return unprotected


def _refuse_unprotected(names: Iterable[str], path: str) -> None:
    """Refuse the scoped tables *names* outside ``schema.mode: external``, if any.

    Raises:
        ConfigError: Naming the tables, sorted, and the setting that protects them.
    """
    ordered = sorted(names)
    if not ordered:
        return
    raise ConfigError(
        f"create_all cannot protect scoped tables {', '.join(ordered)}; run "
        f"create_schema(migrator_url, schema) and set {path}.schema.mode: external"
    )


def check_time_zone_columns(dialect: str, metadata: MetaData) -> None:
    """Refuse a ``Time(timezone=True)`` column on a dialect that drops its offset.

    Postgres stores such a column as ``time with time zone`` and keeps the
    offset; SQLite ignores the zone and stores the time without it.

    Raises:
        ConfigError: When *metadata* holds such a column and *dialect* is not
            Postgres, naming each ``table.column``.
    """
    if dialect == POSTGRES_DIALECT:
        return
    columns = sorted(
        f"{table.name}.{column.name}"
        for table in metadata.tables.values()
        for column in table.columns
        if isinstance(column.type, Time) and column.type.timezone
    )
    if columns:
        raise ConfigError(
            f"dialect {dialect!r} would drop the UTC offset of the Time(timezone=True) "
            f"columns {', '.join(columns)}; declare a JSON column to keep the offset"
        )


async def _run_startup_checks(store: _Store) -> None:
    """Create or verify the store's schema, then drop queued connections.

    The checks read the tables :func:`_prepare_models` compiled into the
    store's metadata, scoped ones included. An in-memory SQLite pool is the
    database itself, so that connection stays. A failed check releases a
    queued pool too: the connection must not sit there after the error. On
    Postgres, a superuser or bypass role is refused in every schema mode:
    it would read the scoped tables of any store sharing the database.
    """
    session_manager, config = store.session_manager, store.schema
    metadata = session_manager.metadata
    scoped = scoped_tables(metadata)
    dialect = session_manager.engine.dialect.name
    unprotected = startup_checks(
        config,
        dialect,
        scoped,
        has_session_settings=session_manager.has_session_settings,
        path=store.path,
    )
    check_time_zone_columns(dialect, metadata)
    if unprotected:
        _logger.warning(
            SqlalchemyEvent.SCOPED_TABLES_UNPROTECTED,
            extra={SqlalchemyKey.TABLES: list(unprotected)},
        )
    try:
        async with session_manager.engine.begin() as connection:
            if dialect == POSTGRES_DIALECT:
                await _reject_privileged_connection(connection, store.path)
            if config.mode == EXTERNAL:
                await _check_external(connection, store, scoped)
            else:
                await connection.run_sync(metadata.create_all)
    finally:
        await _release_queued(session_manager)


async def _probe_connection(store: _Store) -> None:
    """Open one connection and run ``SELECT 1``, then drop queued connections.

    The startup of a backend serving no repository: it compiles no model, so
    no table is created or inspected. On Postgres the refusals that protect
    row-level security still hold. Outside ``schema.mode: external`` it
    refuses scoped tables wherever they are known: those compiled by hand
    into the shared registry, before connecting, and, on the probe's
    connection, any table on the search path with row-level security
    enabled or loom's owner trigger, which an application composed in
    another process (or in this one, into its own metadata) created. It
    also refuses a superuser or bypass role. The engine is used directly,
    not a session, so unbound row-level security settings do not refuse the
    probe. A failure to connect propagates as the driver raised it.

    Raises:
        ConfigError: When a Postgres connection would bypass row-level
            security, or scoped tables exist outside an external schema.
    """
    session_manager = store.session_manager
    postgres = session_manager.engine.dialect.name == POSTGRES_DIALECT
    guarded = postgres and store.schema.mode != EXTERNAL
    if guarded:
        _refuse_unprotected(scoped_tables(store.session_manager.metadata).names, store.path)
    try:
        async with session_manager.engine.connect() as connection:
            await connection.execute(_PROBE)
            if guarded:
                await _refuse_scoped_in_database(connection, store.path)
            if postgres:
                await _reject_privileged_connection(connection, store.path)
    finally:
        await _release_queued(session_manager)


async def _release_queued(session_manager: SessionManager) -> None:
    """Dispose a queued pool, so a prefork parent forks with no connection."""
    if isinstance(session_manager.engine.sync_engine.pool, QueuePool):
        await session_manager.close()


@asynccontextmanager
async def _lifespan(session_manager: SessionManager) -> AsyncIterator[None]:
    """Open nothing up front and release the engine on the way out.

    Schema checks belong to ``startup_checks``. The compiled models stay:
    they belong to the store's metadata.
    """
    try:
        yield
    finally:
        await session_manager.close()


async def _check_external(
    connection: AsyncConnection,
    store: _Store,
    scoped: ScopedTables,
) -> None:
    await _require_tables(connection, store)
    marked = audited_tables(store.session_manager.metadata)
    recording = sorted(t.name for t in marked.values()) if store.schema.audit.enabled else []
    if connection.dialect.name == POSTGRES_DIALECT and (scoped or marked):
        await _check_guard(connection, scoped, store, audited=bool(marked), recording=recording)


async def _require_tables(connection: AsyncConnection, store: _Store) -> None:
    """Refuse an external store whose database lacks a table the models declare."""
    names = [table.name for table in store.session_manager.metadata.sorted_tables]
    present = await connection.run_sync(lambda sync: set(inspect(sync).get_table_names()))
    missing = sorted(name for name in names if name not in present)
    if missing:
        raise ConfigError(
            f"{store.path}.schema.mode is external but tables are missing: {', '.join(missing)}"
        )


async def _startup_problems(
    connection: AsyncConnection,
    guard: str,
    scoped: ScopedTables,
    *,
    audited: bool = False,
    recording: Sequence[str] = (),
    revisions: GuardRevisions = GUARD_REVISIONS,
) -> list[Problem]:
    """Everything the application user can check before this store serves traffic.

    The landing schema, the guard's catalogue, each scoped table's protection
    and the audit log, in that order. The audit log is checked whenever it
    exists, marked tables or not, and an application with audited tables needs
    revision 3 and the log. ``recording`` names the tables that must carry
    their audit trigger, so a model marked but never migrated does not write
    unrecorded rows; those triggers are read only when nothing else differs.
    ``revisions`` are the guard revisions the catalogue is judged against.
    """
    landing = (await connection.execute(_LANDING)).one_or_none()
    if landing is None:
        return [Problem("schema.landing", "current_schema()", "an existing schema", "none")]
    schema = str(landing.schema)
    catalog = await GuardCatalog.read(connection, guard)
    problems = catalog.problems(owner=str(landing.owner), revisions=revisions)
    problems += await GuardCatalog.table_problems(
        connection, guard=guard, schema=schema, scoped=scoped
    )
    log = AuditLog.on(connection, schema=schema, guard=guard)
    problems += await log.startup_problems(audited=audited)
    if not problems:
        problems += await log.trigger_problems(recording)
    return problems


async def _check_guard(
    connection: AsyncConnection,
    scoped: ScopedTables,
    store: _Store,
    *,
    audited: bool = False,
    recording: Sequence[str] = (),
) -> None:
    """Check, as the application user, the guard, every scoped table and the audit log.

    The guard's catalogue, owners, grants, function settings and event
    triggers, and each scoped table's forced row-level security, canonical
    permissive policies and owner trigger bound to this guard. The guard's
    configuration row is not readable here; ``verify`` checks it.
    """
    guard = require_schema_key(store.schema.guard, store.path, "guard")
    problems = await _startup_problems(
        connection, guard, scoped, audited=audited, recording=recording
    )
    if problems:
        details = "; ".join(f"{p.check} {p.subject}: {p.actual}" for p in problems)
        raise ConfigError(
            f"the guard {guard} or the scoped tables differ from what this release of loom "
            f"ships: {details}"
        )
    _warn_audit_horizon(store.key, await AuditLog.on(connection).months_in_current_schema())


def _warn_audit_horizon(store: StoreKey, covered: int | None) -> None:
    """Log when the audit log's partitions run out soon; never refuse to start.

    The application role cannot create partitions, so startup only raises the
    alarm: an error when this month is missing (audited writes fail now), a
    warning with fewer than :data:`AUDIT_HORIZON_WARNING_MONTHS` months left.
    """
    if covered is None or covered >= AUDIT_HORIZON_WARNING_MONTHS:
        return
    if covered == 0:
        _logger.error(SqlalchemyEvent.AUDIT_PARTITION_MISSING, extra={StoresKey.STORE: store})
    else:
        _logger.warning(
            SqlalchemyEvent.AUDIT_PARTITIONS_NEARLY_EXHAUSTED,
            extra={StoresKey.STORE: store, SqlalchemyKey.MONTHS_COVERED: covered},
        )


async def _refuse_scoped_in_database(connection: AsyncConnection, path: str) -> None:
    """Refuse the protected tables on the search path; see :func:`_probe_connection`.

    Raises:
        ConfigError: As :func:`_refuse_unprotected`.
    """
    found = await connection.execute(_SCOPED_ON_SEARCH_PATH, {"owner_trigger": OWNER_TRIGGER})
    _refuse_unprotected(found.scalars(), path)


async def _reject_privileged_connection(connection: AsyncConnection, path: str) -> None:
    """Refuse a connection whose role ignores row-level security, naming the store's *path*."""
    if (await connection.execute(_PRIVILEGED_ROLE)).scalar():
        raise ConfigError(
            f"{path}.url connects as a superuser or a bypass role, which ignores "
            "row-level security; use the URL of a read or write database user"
        )


__all__ = ["SQLAlchemyStorePlugin"]
