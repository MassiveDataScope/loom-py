"""The ``sqlalchemy`` store backend."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, ClassVar, Final

from sqlalchemy import MetaData, Time, inspect, text
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.config import ConfigContext, ConfigError
from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel
from loom.core.model.introspection import ModelDeclaration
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
from loom.core.stores.encryption import ENCRYPTION_SECTION, EncryptionConfig, FieldCipher
from loom.core.stores.event import StoresKey
from loom.core.stores.plugin import StoreWiring, no_model_preparation
from loom.core.stores.profile import StorePluginContext
from loom.stores.sqlalchemy.encrypted import CIPHER_KEY
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.registry import SQLAlchemyRepositoryBuilder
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
    RowSecurity,
)
from loom.stores.sqlalchemy.rls.owner_protection import OwnerProtection
from loom.stores.sqlalchemy.rls.provider import DeferredScopedSettings, install_pool_reset
from loom.stores.sqlalchemy.schema import configured_naming_convention
from loom.stores.sqlalchemy.scoped_ddl import POSTGRES_DIALECT, check_dialect
from loom.stores.sqlalchemy.session_manager import SessionManager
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
        settings: The scoped session settings, when this store's sessions carry them.
        encryption: The ``stores.settings.encryption`` section, when present.
    """

    key: StoreKey
    path: str
    schema: SchemaConfig
    session_manager: SessionManager
    settings: DeferredScopedSettings | None = None
    encryption: EncryptionConfig | None = None

    @classmethod
    def open(
        cls,
        spec: StoreSpec,
        config: DatabaseConfig,
        context: StorePluginContext,
        *,
        encryption: EncryptionConfig | None,
    ) -> _Store:
        """The store ``spec`` names, with its session manager built and no connection open.

        A Postgres store in ``schema.mode: external`` carries scoped session
        settings; its pooled connections are reset when they return. A
        connection-only store compiles no model, so it has no metadata of its own.
        """
        postgres = config.backend_name == POSTGRES_DIALECT
        settings = (
            DeferredScopedSettings(config.schema.scopes, path=spec.path)
            if config.schema.mode == EXTERNAL and postgres
            else None
        )
        metadata = (
            None
            if context.connection_only
            else MetaData(
                naming_convention=configured_naming_convention(
                    config.schema.naming_convention, path=spec.path
                )
            )
        )
        session_manager = SessionManager.build(
            config,
            context.profile,
            pool_metrics=context.pool_metrics,
            database=spec.key,
            session_settings=settings,
            metadata=metadata,
        )
        if settings is not None:
            install_pool_reset(session_manager.engine)
        return cls(
            key=spec.key,
            path=spec.path,
            schema=config.schema,
            session_manager=session_manager,
            settings=settings,
            encryption=encryption,
        )

    def prepare_models(self, models: Sequence[type[BaseModel]]) -> None:
        """Compile the discovered models into the store's metadata and bind row-level security.

        The database is not contacted. A later ``startup_checks`` is what creates
        or verifies the schema, from the scoped tables this compilation captured.
        The encryption keys are read only when a model has encrypted columns.

        Raises:
            ConfigError: When a model has encrypted columns and the
                ``stores.settings.encryption`` section is missing or its keys are invalid.
        """
        if not models:
            _logger.warning(SqlalchemyEvent.NO_MODELS_DISCOVERED, extra={StoresKey.STORE: self.key})
        self._attach_cipher(models)
        compilation = self.session_manager.compilation
        compilation.compile_all(*models, store=self.key)
        if self.settings is None:
            return
        self.settings.attach(compilation.scoped)

    def _attach_cipher(self, models: Sequence[type[BaseModel]]) -> None:
        """Give the metadata the cipher its encrypted columns are compiled with.

        Raises:
            ConfigError: As :meth:`prepare_models`.
        """
        encrypted = sorted(
            model.__qualname__ for model in models if ModelDeclaration(model).encrypted_columns
        )
        if not encrypted:
            return
        if self.encryption is None:
            raise ConfigError(
                f"models with encrypted columns ({', '.join(encrypted)}) need the "
                f"{ENCRYPTION_SECTION} section"
            )
        cipher = FieldCipher.from_config(self.encryption)
        self.session_manager.metadata.info[CIPHER_KEY] = cipher

    def startup_checks(self, dialect: str, scoped: ScopedTables) -> tuple[str, ...]:
        """Decide what startup may do; return the scoped tables left unprotected on purpose.

        Args:
            dialect: The engine's dialect name.
            scoped: The scoped tables compiled for the store.

        Raises:
            ConfigError: When ``create_all`` would run with the application's session
                settings, when scoped tables exist on a non-Postgres dialect without
                the opt-out, or when ``create_all`` meets scoped tables, or a store with
                ``schema.roles`` and no guard, on Postgres.
        """
        allow = self.schema.allow_unprotected_dialect
        if self.schema.mode == EXTERNAL:
            return check_dialect(dialect, scoped.names, allow_unprotected=allow, path=self.path)
        if self.session_manager.has_session_settings:
            raise ConfigError(
                "the schema is never created with the application's session settings; "
                f"use {self.path}.schema.mode: external and StoreSchema.create_tables(migrator_url)"
            )
        unprotected = check_dialect(dialect, scoped.names, allow_unprotected=allow, path=self.path)
        if dialect == POSTGRES_DIALECT:
            self._refuse_unprotected(scoped.names)
            self._refuse_owner_store()
        return unprotected

    def _refuse_unprotected(self, names: Iterable[str]) -> None:
        """Refuse the scoped tables *names* outside ``schema.mode: external``, if any.

        Raises:
            ConfigError: Naming the tables, sorted, and the setting that protects them.
        """
        ordered = sorted(names)
        if not ordered:
            return
        raise ConfigError(
            f"create_all cannot protect scoped tables {', '.join(ordered)}; run "
            f"StoreSchema.create_tables(migrator_url) and set {self.path}.schema.mode: external"
        )

    def _refuse_owner_store(self) -> None:
        """Refuse ``create_all`` for a store with ``schema.roles`` and no guard.

        Raises:
            ConfigError: Naming the setting that leaves the tables to their owner.
        """
        if self.schema.roles is None or self.schema.guard is not None:
            return
        raise ConfigError(
            "create_all cannot create tables as the application user for a store with "
            "schema.roles and no schema.guard; run StoreSchema.create_tables(migrator_url) and "
            f"set {self.path}.schema.mode: external"
        )

    async def run_startup_checks(self) -> None:
        """Create or verify the store's schema.

        The checks read the tables :meth:`prepare_models` compiled into the
        store's metadata, scoped ones included. On Postgres, a superuser or
        bypass role is refused in every schema mode: it would read the scoped
        tables of any store sharing the database.
        """
        session_manager, config = self.session_manager, self.schema
        metadata = session_manager.metadata
        scoped = session_manager.compilation.scoped
        dialect = session_manager.engine.dialect.name
        unprotected = self.startup_checks(dialect, scoped)
        check_time_zone_columns(dialect, metadata)
        if unprotected:
            _logger.warning(
                SqlalchemyEvent.SCOPED_TABLES_UNPROTECTED,
                extra={SqlalchemyKey.TABLES: list(unprotected)},
            )
        async with session_manager.startup_check() as engine, engine.begin() as connection:
            if dialect == POSTGRES_DIALECT:
                await self._reject_privileged_connection(connection)
            if config.mode == EXTERNAL:
                await self._check_external(connection, scoped)
            else:
                await connection.run_sync(metadata.create_all)

    async def probe_connection(self) -> None:
        """Open one connection and run ``SELECT 1``.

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
        session_manager = self.session_manager
        postgres = session_manager.engine.dialect.name == POSTGRES_DIALECT
        guarded = postgres and self.schema.mode != EXTERNAL
        if guarded:
            self._refuse_unprotected(session_manager.compilation.scoped.names)
        async with session_manager.startup_check() as engine, engine.connect() as connection:
            await connection.execute(_PROBE)
            if guarded:
                await self._refuse_scoped_in_database(connection)
            if postgres:
                await self._reject_privileged_connection(connection)

    async def _check_external(self, connection: AsyncConnection, scoped: ScopedTables) -> None:
        await self._require_tables(connection)
        marked = self.session_manager.compilation.audited
        recording = sorted(t.name for t in marked.values()) if self.schema.audit.enabled else []
        if connection.dialect.name != POSTGRES_DIALECT or not (scoped or marked):
            return
        if self.schema.guard is None:
            await self._check_row_security(connection, scoped)
            return
        await self._check_guard(connection, scoped, audited=bool(marked), recording=recording)

    async def _check_row_security(self, connection: AsyncConnection, scoped: ScopedTables) -> None:
        """Check, as the application user, every scoped table of a store without a guard.

        Each one exists, has forced row-level security and exactly the expected
        permissive policies. ``verify`` compares the policies' expressions.

        Raises:
            ConfigError: When the store declares what needs a guard, or a table differs.
        """
        marked = self.session_manager.compilation.audited
        OwnerProtection.require_supported(
            scoped, marked.values(), self.schema.database_users, path=self.path
        )
        landing = (await connection.execute(_LANDING)).one_or_none()
        if landing is None:
            raise ConfigError(f"{self.path}.url lands in no schema: set its search_path")
        problems = await RowSecurity.table_problems(
            connection, schema=str(landing.schema), scoped=scoped
        )
        if problems:
            details = "; ".join(f"{p.check} {p.subject}: {p.actual}" for p in problems)
            raise ConfigError(f"{self.path}: the scoped tables are not protected: {details}")

    async def _require_tables(self, connection: AsyncConnection) -> None:
        """Refuse an external store whose database lacks a table the models declare."""
        names = [table.name for table in self.session_manager.metadata.sorted_tables]
        present = await connection.run_sync(lambda sync: set(inspect(sync).get_table_names()))
        missing = sorted(name for name in names if name not in present)
        if missing:
            raise ConfigError(
                f"{self.path}.schema.mode is external but tables are missing: {', '.join(missing)}"
            )

    async def startup_problems(
        self,
        connection: AsyncConnection,
        scoped: ScopedTables,
        *,
        audited: bool = False,
        recording: Sequence[str] = (),
        revisions: GuardRevisions = GUARD_REVISIONS,
    ) -> list[Problem]:
        """Everything the application user can check before this store serves traffic.

        The landing schema, this store's guard catalogue, each scoped table's
        protection and the audit log, in that order. The audit log is checked
        whenever it exists, marked tables or not, and an application with
        audited tables needs revision 3 and the log. ``recording`` names the
        tables that must carry their audit trigger, so a model marked but never
        migrated does not write unrecorded rows; those triggers are read only
        when nothing else differs. ``revisions`` are the guard revisions the
        catalogue is judged against.

        Raises:
            ConfigError: When the store's section declares no ``schema.guard``.
        """
        guard = self._guard
        landing = (await connection.execute(_LANDING)).one_or_none()
        if landing is None:
            return [Problem("schema.landing", "current_schema()", "an existing schema", "none")]
        schema = str(landing.schema)
        catalog = await GuardCatalog.read(connection, guard)
        problems = catalog.problems(owner=str(landing.owner), revisions=revisions)
        problems += await catalog.table_problems(connection, schema=schema, scoped=scoped)
        log = AuditLog.on(connection, schema=schema)
        problems += await log.startup_problems(audited=audited, guard=guard)
        if not problems:
            problems += await log.trigger_problems(recording)
        return problems

    async def _check_guard(
        self,
        connection: AsyncConnection,
        scoped: ScopedTables,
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
        guard = self._guard
        problems = await self.startup_problems(
            connection, scoped, audited=audited, recording=recording
        )
        if problems:
            details = "; ".join(f"{p.check} {p.subject}: {p.actual}" for p in problems)
            raise ConfigError(
                f"the guard {guard} or the scoped tables differ from what this release "
                f"of loom ships: {details}"
            )
        self.warn_audit_horizon(await AuditLog.on(connection).months_covered())

    @property
    def _guard(self) -> str:
        """The guard schema this store's section names.

        Raises:
            ConfigError: When ``schema.guard`` is not declared.
        """
        return require_schema_key(self.schema.guard, self.path, "guard")

    async def readiness(self) -> bool:
        """Probe the database with ``SELECT 1``.

        Any failure is logged with its traceback and reported as not ready: the
        probe exists to be answered, never to raise.
        """
        try:
            async with self.session_manager.session() as session:
                await session.execute(_PROBE)
        except Exception:
            _logger.warning(SqlalchemyEvent.READINESS_PROBE_FAILED, exc_info=True)
            return False
        return True

    def warn_audit_horizon(self, covered: int | None) -> None:
        """Log when the audit log's partitions run out soon; never refuse to start.

        The application role cannot create partitions, so startup only raises the
        alarm: an error when this month is missing (audited writes fail now), a
        warning with fewer than :data:`AUDIT_HORIZON_WARNING_MONTHS` months left.
        """
        if covered is None or covered >= AUDIT_HORIZON_WARNING_MONTHS:
            return
        if covered == 0:
            _logger.error(
                SqlalchemyEvent.AUDIT_PARTITION_MISSING, extra={StoresKey.STORE: self.key}
            )
        else:
            _logger.warning(
                SqlalchemyEvent.AUDIT_PARTITIONS_NEARLY_EXHAUSTED,
                extra={StoresKey.STORE: self.key, SqlalchemyKey.MONTHS_COVERED: covered},
            )

    async def _refuse_scoped_in_database(self, connection: AsyncConnection) -> None:
        """Refuse the protected tables on the search path; see :meth:`probe_connection`.

        Raises:
            ConfigError: As :meth:`_refuse_unprotected`.
        """
        found = await connection.execute(_SCOPED_ON_SEARCH_PATH, {"owner_trigger": OWNER_TRIGGER})
        self._refuse_unprotected(found.scalars())

    async def _reject_privileged_connection(self, connection: AsyncConnection) -> None:
        """Refuse a connection whose role ignores row-level security, naming this store's path."""
        if (await connection.execute(_PRIVILEGED_ROLE)).scalar():
            raise ConfigError(
                f"{self.path}.url connects as a superuser or a bypass role, which ignores "
                "row-level security; use the URL of a read or write database user"
            )


class SQLAlchemyStorePlugin:
    """Backend for ``stores.<name>.backend: sqlalchemy``.

    Reads the section of the store the host hands it (``context.store``) and
    ``stores.settings.cursors``, opens one engine shared by the unit of work and
    every repository of that store, compiles its models into a metadata of its
    own, creates their tables at startup and disposes the engine at shutdown.
    Built connection-only, its startup probes the connection instead.
    """

    name: ClassVar[str] = SQLALCHEMY_BACKEND
    repository_type: ClassVar[type[Any]] = SQLAlchemyRepository
    session_type: ClassVar[type[Any] | None] = SessionManager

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
            ctx: Configuration context holding the ``stores.settings.cursors`` section
                and, for models with encrypted columns, ``stores.settings.encryption``.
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
        store = _Store.open(
            spec,
            spec.decode(DatabaseConfig),
            context,
            encryption=ctx.section_optional(ENCRYPTION_SECTION, EncryptionConfig),
        )
        session_manager, settings = store.session_manager, store.settings
        module: Callable[[LoomContainer], None]
        prepare: Callable[[Sequence[type[BaseModel]]], None]
        elevation: SQLAlchemyStoreElevation | None = None
        if context.connection_only:
            module = session_manager.register
            prepare = no_model_preparation
            check: Callable[[], Awaitable[None]] = store.probe_connection
        else:
            module = SQLAlchemyRepositoryBuilder(
                session_manager=session_manager, cursor_codec=context.cursor_codec
            ).registration_module(models, repository_type=self.repository_type)
            prepare = store.prepare_models
            check = store.run_startup_checks
            if settings is not None:
                elevation = SQLAlchemyStoreElevation(session_manager)
        return StoreWiring(
            uow_factory=SQLAlchemyUnitOfWorkFactory(session_manager),
            repo_registration_module=module,
            lifespan_init=session_manager.lifespan,
            prepare_models=prepare,
            startup_checks=check,
            readiness=store.readiness,
            elevation=elevation,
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


__all__ = ["SQLAlchemyStorePlugin"]
