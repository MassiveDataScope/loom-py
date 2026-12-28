"""Load one store schema from its configuration for Alembic and the schema tools.

``StoreSchema.from_config`` is the single entry point the Alembic environment, the
command line and the schema tools share: it loads the files given, in order, the
way the application's runtime loads them, discovers the models the same way the
server does, compiles them into a ``MetaData`` owned by the returned
``StoreSchema`` and builds the bootstrap declaration from one store's
section, ``stores.default`` unless another is named. Only that store's models
are compiled. A missing key raises ``ConfigError`` naming it; nothing is defaulted.
``StoreSchema.from_alembic_config`` and ``StoreSchema.migration_database`` read
what an Alembic run records: the schema, its ``-x config=`` files and its URL.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Final

from alembic import command
from alembic.util.exc import CommandError
from sqlalchemy import MetaData
from sqlalchemy.exc import DBAPIError

from loom.connections.aws import AwsSecretReader
from loom.core.config import ConfigError, ConfigSection
from loom.core.config.application import AppConfig, LoadedConfig
from loom.core.discovery.scanner import PackageScanner
from loom.core.errors import InvalidValue
from loom.core.locator import add_code_path
from loom.core.model import BaseModel
from loom.core.model.audited import AuditedTables
from loom.core.model.introspection import ModelDeclaration
from loom.core.model.scoped import ScopedTable, ScopedTables
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import (
    DEFAULT_STORE,
    SQLALCHEMY_BACKEND,
    StoreCatalog,
    StoreKey,
)
from loom.core.stores.database import DatabaseConfig
from loom.core.stores.event import StoresKey
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.integrity import sqlstate_of
from loom.stores.sqlalchemy.rls.config import BootstrapConfig
from loom.stores.sqlalchemy.rls.owner_protection import OwnerProtection
from loom.stores.sqlalchemy.rls.protection import SchemaProtection
from loom.stores.sqlalchemy.rls.provider import DeferredScopedSettings
from loom.stores.sqlalchemy.rls.schema_guard import GUARD_SQLSTATE, GuardPurpose, SchemaGuard
from loom.stores.sqlalchemy.rls.verify import Report, _StoreVerifier
from loom.stores.sqlalchemy.schema import SqlCompilation, configured_naming_convention
from loom.stores.sqlalchemy.scoped_ddl import (
    DEFAULT_LOCK_TIMEOUT,
    POSTGRES_DIALECT,
    SCHEMA_KEY,
    GuardProtection,
    check_dialect,
    validate_timeout,
)

if TYPE_CHECKING:
    from alembic.config import Config

    from loom.stores.sqlalchemy.migrations.upgrade import UpgradeReport

SQLALCHEMY_URL: Final = "sqlalchemy.url"
_CONFIG_ARGUMENT: Final = "config="

_log = logging.getLogger(__name__)


class AlembicAttribute(StrEnum):
    """The keys loom reads from an Alembic configuration's ``attributes``.

    ``STORE_SCHEMA`` holds the :class:`StoreSchema` to migrate; ``READ_ONLY``,
    set by ``check``, makes the run take no lock and change nothing.
    """

    STORE_SCHEMA = "loom.store_schema"
    READ_ONLY = "loom.read_only"


@dataclass(frozen=True, slots=True)
class StoreSchema:
    """One store schema: its models compiled into their own metadata and its declarations.

    Attributes:
        bootstrap: The protection's declaration; set when the store declares
            scoped or audited tables, or ``schema.roles`` without
            ``schema.guard``, else ``None``. Without ``schema.guard``
            the schema's owner protects the tables with plain SQL.
        store: The store whose models and declarations these are.
    """

    models: tuple[type, ...]
    metadata: MetaData
    database: DatabaseConfig
    bootstrap: BootstrapConfig | None
    scoped: ScopedTables
    scope_sources: Mapping[str, str]
    store: StoreKey = DEFAULT_STORE
    audited: AuditedTables = field(default_factory=dict)

    @classmethod
    def from_config(
        cls,
        *paths: str | os.PathLike[str],
        store: StoreKey = DEFAULT_STORE,
        installed: InstalledEntryPoints | None = None,
    ) -> StoreSchema:
        """Load, discover and compile the models of one store, as the application's runtime does.

        *paths* load through :meth:`~loom.core.config.application.LoadedConfig.from_sources`
        with the built-in resolvers: merged left to right, a later one winning,
        a directory standing for ``base.yaml`` and the ``LOOM_ENV`` overlay, and
        the default config directory when none is given. The ``app`` section
        follows :meth:`~loom.core.config.application.AppConfig.from_config`. The
        models of other stores are left out, and a log line names those stores.

        Args:
            *paths: The configuration files or directories, merged left to right.
            store: The store whose models are compiled.
            installed: The entry points plugins resolve from; read from the environment when
                omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
                An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
                store plugins and check sets are entry points too and are not added.
                Each call without it reads the environment: a process that calls this
                repeatedly, such as a warm Lambda, reads once and passes ``installed``.

        Raises:
            ConfigError: When a path is missing, a required key is absent or a
                value has the wrong shape; the message names the key.
        """
        loaded = LoadedConfig.from_sources(*paths, secret_reader=AwsSecretReader())
        app = AppConfig.from_config(loaded.config)
        add_code_path(app.code_path, loaded.config_root)
        if installed is None:
            installed = InstalledEntryPoints.read()
        catalog = StoreCatalog.from_config(loaded.config, installed=installed)
        spec = catalog.require(
            store, backend=SQLALCHEMY_BACKEND, purpose="the application's schema"
        )
        database = spec.decode(DatabaseConfig)
        stores = catalog.models_by_store(
            PackageScanner(app.packages, entry_points=app.entry_points, installed=installed)
            .discover()
            .models
        )
        models = stores.get(store, ())
        skipped = sorted(key for key, held in stores.items() if held and key != store)
        if skipped:
            _log.info(
                SqlalchemyEvent.STORES_NOT_LOADED,
                extra={StoresKey.STORE: store, SqlalchemyKey.SKIPPED_STORES: skipped},
            )
        return cls._from_models(models, database, path=spec.path, store=store)

    @classmethod
    def _from_models(
        cls,
        models: Sequence[type[BaseModel]],
        database: DatabaseConfig,
        *,
        path: str,
        store: StoreKey,
    ) -> StoreSchema:
        """Compile *models*, all of *store*, with its *database* section, read from *path*.

        Raises:
            ConfigError: When the section lacks a key its models need, naming it,
                when ``schema.migrations`` does not hold each table in one group, or,
                with ``schema.roles`` and no guard, an unscoped model declares no
                ``__privileges__``, naming every such table.
        """
        schema = database.schema
        metadata = MetaData(
            naming_convention=configured_naming_convention(schema.naming_convention, path=path)
        )
        if (name := schema.validated_name(path)) is not None and schema.guard is not None:
            metadata.info[SCHEMA_KEY] = name
        if schema.migrations is not None:
            packages = {entry.name: entry.models for entry in schema.migrations}
            ungrouped = sorted(
                declared.table_name
                for declared in map(ModelDeclaration, models)
                if declared.group_among(packages) is None
            )
            if ungrouped:
                raise ConfigError(
                    f"{path}.schema.migrations holds these tables in no group or in two: "
                    f"{', '.join(ungrouped)}; write in each group's models the packages of its "
                    "models"
                )
        compilation = SqlCompilation.for_metadata(metadata)
        compilation.compile_all(*models, store=store)
        scoped = compilation.scoped
        audited = dict(compilation.audited)
        is_migrated = bool(scoped or audited) or (schema.guard is None and schema.roles is not None)
        if schema.guard is not None:
            SchemaGuard.require_expressible(scoped, path=path)
        elif is_migrated:
            OwnerProtection.require_supported(
                scoped, audited.values(), schema.database_users, path=path
            )
            declarations = map(ModelDeclaration, models)
            undeclared = sorted(
                declared.table_name for declared in declarations if declared.lacks_privileges
            )
            if schema.roles is not None and undeclared:
                raise ConfigError(
                    f"{path}: tables without __privileges__: {', '.join(undeclared)}; declare "
                    "__privileges__ on the model or its base class, {} for none"
                )
        bootstrap = BootstrapConfig.from_schema_config(schema, path) if is_migrated else None
        return cls(
            models=tuple(models),
            metadata=metadata,
            database=database,
            bootstrap=bootstrap,
            scoped=scoped,
            scope_sources=(
                DeferredScopedSettings(schema.scopes, path=path).declared_bindings(scoped)
                if scoped
                else {}
            ),
            store=store,
            audited=audited,
        )

    @classmethod
    def from_alembic_config(cls, config: Config) -> StoreSchema:
        """The store an Alembic run migrates.

        It is the schema the caller recorded under
        ``config.attributes[AlembicAttribute.STORE_SCHEMA]``;
        else :meth:`from_config` loads the files the command line names with
        ``-x config=<path>``, the ``-x`` arguments ``get_x_argument()`` returns,
        in the order given and repeats kept. With none it loads the default
        config directory. Other ``-x`` arguments are left alone.

        Raises:
            ConfigError: As :meth:`from_config` does.
        """
        recorded: StoreSchema | None = config.attributes.get(AlembicAttribute.STORE_SCHEMA)
        if recorded is not None:
            return recorded
        arguments: list[str] = getattr(config.cmd_opts, "x", None) or []
        return cls.from_config(
            *(
                argument.removeprefix(_CONFIG_ARGUMENT)
                for argument in arguments
                if argument.startswith(_CONFIG_ARGUMENT)
            )
        )

    def migration_database(self, config: Config) -> DatabaseConfig:
        """This store's section at the URL *config* records as ``sqlalchemy.url``.

        Raises:
            ConfigError: When ``sqlalchemy.url`` is missing or empty, or the URL does
                not fit the section (a timeout on a URL that is not asyncpg).
        """
        url = config.get_main_option(SQLALCHEMY_URL)
        if not url:
            raise ConfigError(f"set {SQLALCHEMY_URL} in the Alembic configuration")
        return self.database_at(url, source=SQLALCHEMY_URL)

    def database_at(self, url: str, *, source: str) -> DatabaseConfig:
        """This store's section at another database login's *url*.

        Args:
            url: The login's URL.
            source: The variable or argument *url* came from, which a refusal names.

        Raises:
            ConfigError: When the URL does not fit the section (a timeout on a URL
                that is not asyncpg), naming *source*.
        """
        try:
            return self.database.with_url(url)
        except InvalidValue as exc:
            raise ConfigError(f"{source}: {exc}") from exc

    @property
    def recording_audit_tables(self) -> AuditedTables:
        """The audited tables that record rows: the marked ones while ``schema.audit.enabled``."""
        return self.audited if self.database.schema.audit.enabled else {}

    @property
    def path(self) -> str:
        """Dotted path of the store section the declarations were read from, which messages name."""
        return f"{ConfigSection.STORES}.{self.store}"

    def require_bootstrap(self, purpose: str) -> BootstrapConfig:
        """Return the protection's declaration, which *purpose* (``"migrations"``, ...) needs.

        Raises:
            ConfigError: When the store declares no scoped or audited table and,
                without a guard, no ``schema.roles``, naming what to declare.
        """
        if self.bootstrap is not None:
            return self.bootstrap
        if self.database.schema.guard is not None:
            raise ConfigError(f"{purpose} need scoped or audited tables; {self.path} declares none")
        raise ConfigError(
            f"{purpose} need {self.path}.schema.roles; declare it with schema.name, "
            "schema.database_users, schema.groups and schema.version_tables"
        )

    @property
    def is_protected_by_owner(self) -> bool:
        """Whether the schema's owner runs the store's tables, with plain SQL.

        False for a store with a ``schema.guard``, and for one without
        ``schema.roles`` that declares no scoped or audited table.
        """
        return self.bootstrap is not None and not self.bootstrap.is_guarded

    def protection(self, *, purpose: GuardPurpose) -> SchemaProtection:
        """What protects this store's tables: its guard, or the owner's plain SQL.

        Raises:
            ConfigError: As :meth:`require_bootstrap`, or when a declared name is invalid.
        """
        if self.require_bootstrap(purpose).is_guarded:
            return SchemaGuard.from_store(self, purpose=purpose)
        return OwnerProtection.from_store(self, purpose=purpose)

    @property
    def unscoped_grants(self) -> Mapping[str, tuple[list[str], list[str]]]:
        """The readers' and writers' privileges of each unscoped table that declares any."""
        return {
            declared.table_name: GuardProtection.group_privilege_names(declared.privileges)
            for declared in self._unscoped_declarations()
            if declared.privileges
        }

    @property
    def owner_grants(self) -> Mapping[str, tuple[list[str], list[str]]]:
        """The grants the schema's owner sets on each unscoped model table, without a guard.

        Every such table is listed, with two empty lists when it declares no privilege.
        """
        return {
            declared.table_name: GuardProtection.group_privilege_names(declared.privileges)
            for declared in self._unscoped_declarations()
        }

    def _unscoped_declarations(self) -> Iterator[ModelDeclaration]:
        declarations = (ModelDeclaration(model) for model in self.models)
        return (declared for declared in declarations if not declared.is_row_scoped)

    def require_partitioned(self, model: type | str) -> ScopedTable:
        """The range-partitioned scoped table of ``model``, a model class or its table name.

        Raises:
            ConfigError: When ``model`` is not a range-partitioned scoped table
                of this store.
        """
        name = model if isinstance(model, str) else ModelDeclaration(model).table_name
        table = self.scoped.partitioned(name)
        if table is None:
            raise ConfigError(
                f"{name!r} is not a range-partitioned scoped table of this application"
            )
        return table

    def check(self, config: Config) -> None:
        """Fail when the models, the database or the guard registry disagree.

        A store without a guard keeps no registry, so the schema itself is
        reviewed against the models, policies and grants included.

        Tables and columns are compared by Alembic's autogenerate on this schema,
        which replaces any schema *config* records; the registry is compared against the
        application's scoped tables. Partitions are in neither:
        :meth:`RevisionLine.include_object` keeps autogenerate away from tables the
        models do not declare, and a registered partition of a partitioned scoped
        table is not registry drift. On a guard's store policy and privilege drift
        belong to :meth:`verify`. Call it from a thread without a running loop.

        The protection is built before anything is written on *config*.

        Raises:
            ConfigError: Naming the first drift found.
        """
        protection = self.protection(purpose=GuardPurpose.MIGRATIONS)
        config.attributes[AlembicAttribute.STORE_SCHEMA] = self
        config.attributes[AlembicAttribute.READ_ONLY] = True
        try:
            command.check(config)
        except CommandError as exc:
            raise ConfigError(f"schema drift: {exc}") from exc
        except DBAPIError as exc:
            if sqlstate_of(exc) != GUARD_SQLSTATE:
                raise
            raise ConfigError(f"guard assertion failed: {exc.orig}") from exc
        finally:
            del config.attributes[AlembicAttribute.READ_ONLY]
        asyncio.run(protection.require_matching_models_at(self.migration_database(config)))

    async def upgrade(self, migrator_url: str) -> UpgradeReport:
        """Apply every group of ``schema.migrations`` to head, in the order declared.

        Each group runs through its own ``env.py`` in a thread, with this schema;
        cancelling the call does not stop the running group. A group that fails,
        the connection included, is reported, not raised, and no later one runs:
        check the report's ``ok``. Run one upgrade at a time per process, because
        Alembic's context is process-wide.

        Raises:
            ConfigError: Before connecting, when the store declares no
                ``schema.migrations``, a group's ``script_location`` holds no script
                tree or *migrator_url* does not fit the store section.
        """
        from loom.stores.sqlalchemy.migrations.upgrade import _StoreUpgrade

        return await _StoreUpgrade.from_store(self, migrator_url).run()

    async def verify(self, url: str) -> Report:
        """Compare the database with this schema's declaration.

        The privileged reader's URL uses the store's driver arguments. A store
        with no :attr:`bootstrap` returns a clean report without connecting; one
        without a guard is compared on everything but a guard's.

        Raises:
            ConfigError: When the URL does not fit the store section.
        """
        return await _StoreVerifier.verify(url, self)

    async def create_tables(
        self, migrator_url: str, *, lock_timeout: str = DEFAULT_LOCK_TIMEOUT
    ) -> None:
        """Run ``create_all`` on this store's metadata through the migrator.

        *migrator_url* is connected with the store's driver arguments.

        On a store with a guard, :meth:`SchemaGuard.create_tables
        <loom.stores.sqlalchemy.rls.schema_guard.SchemaGuard.create_tables>` takes
        the schema's lock, checks the migrator, creates and protects every table
        and reconciles the audited ones, in one transaction. Without a guard,
        :meth:`OwnerProtection.create_tables
        <loom.stores.sqlalchemy.rls.owner_protection.OwnerProtection.create_tables>`
        protects the tables this call creates and reviews the schema; on a dialect
        other than Postgres it only creates them.

        Raises:
            ConfigError: When *migrator_url* does not fit the store section, scoped tables
                exist on a non-Postgres dialect without the opt-out, a name the store declares
                is invalid, or the migrator does not act as the owner inside the application
                schema on a guard at a compatible revision with both its event triggers.
        """
        try:
            validate_timeout(lock_timeout)
        except ValueError as exc:
            raise ConfigError(f"create_tables: {exc}") from exc
        database = self.database_at(migrator_url, source="migrator_url")
        check_dialect(
            database.backend_name,
            self.scoped.names,
            allow_unprotected=self.database.schema.allow_unprotected_dialect,
            path=self.path,
        )
        async with StoreEngine(database).connect() as connection, connection.begin():
            is_plain = self.is_protected_by_owner and database.backend_name != POSTGRES_DIALECT
            if self.bootstrap is None or is_plain:
                await connection.run_sync(self.metadata.create_all)
            else:
                protection = self.protection(purpose=GuardPurpose.CREATE_SCHEMA)
                await connection.run_sync(protection.create_tables, lock_timeout)
