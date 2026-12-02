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

import logging
import os
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Final, get_args

from sqlalchemy import MetaData

from loom.connections.resolvers import with_built_in_resolvers
from loom.core.config import ConfigError, ConfigSection
from loom.core.config.application import AppConfig, LoadedConfig
from loom.core.discovery.scanner import PackageScanner
from loom.core.errors import InvalidValue
from loom.core.locator import add_code_path
from loom.core.model.audited import AuditedTables
from loom.core.model.introspection import ModelDeclaration
from loom.core.model.scoped import ScopedTable, ScopedTables
from loom.core.schema_names import SchemaNames, schema_identifier
from loom.core.stores.catalog import (
    DEFAULT_STORE,
    SQLALCHEMY_BACKEND,
    StoreKey,
    load_catalog,
)
from loom.core.stores.database import (
    DatabaseConfig,
    SchemaConfig,
    SchemaUser,
    require_schema_key,
)
from loom.core.stores.event import StoresKey
from loom.stores.sqlalchemy.event import SqlalchemyEvent, SqlalchemyKey
from loom.stores.sqlalchemy.rls.config import (
    Access,
    BootstrapConfig,
    DatabaseRoles,
    DatabaseUser,
)
from loom.stores.sqlalchemy.schema import (
    audited_tables,
    compile_all,
    configured_naming_convention,
    scoped_tables,
)
from loom.stores.sqlalchemy.scoped_ddl import SCHEMA_KEY

if TYPE_CHECKING:
    from alembic.config import Config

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


_SCOPE_SOURCE = re.compile(r"^(identity|request)\.[A-Za-z_]\w*$")


@dataclass(frozen=True, slots=True)
class StoreSchema:
    """One store schema: its models compiled into their own metadata and its declarations.

    Attributes:
        bootstrap: The guard's declaration; set when the store declares scoped
            or audited tables, which need the guard, else ``None``.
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
        cls, *paths: str | os.PathLike[str], store: StoreKey = DEFAULT_STORE
    ) -> StoreSchema:
        """Load, discover and compile the models of one store, as the application's runtime does.

        *paths* load through :meth:`~loom.core.config.application.LoadedConfig.from_sources`
        with the built-in resolvers: merged left to right, a later one winning,
        a directory standing for ``base.yaml`` and the ``LOOM_ENV`` overlay, and
        the default config directory when none is given. The ``app`` section
        follows :meth:`~loom.core.config.application.AppConfig.from_config`. The
        models of other stores are left out, and a log line names those stores.

        Raises:
            ConfigError: When a path is missing, a required key is absent or a
                value has the wrong shape; the message names the key.
        """
        loaded = LoadedConfig.from_sources(*paths, resolvers=with_built_in_resolvers())
        app = AppConfig.from_config(loaded.config)
        catalog = load_catalog(loaded.config)
        spec = catalog.require(
            store, backend=SQLALCHEMY_BACKEND, purpose="the application's schema"
        )
        database = spec.decode(DatabaseConfig)
        add_code_path(app.code_path, loaded.config_root)
        stores = catalog.models_by_store(
            PackageScanner(app.packages, entry_points=app.entry_points).discover().models
        )
        models = stores.get(store, ())
        skipped = sorted(key for key, held in stores.items() if held and key != store)
        if skipped:
            _log.info(
                SqlalchemyEvent.STORES_NOT_LOADED,
                extra={StoresKey.STORE: store, SqlalchemyKey.SKIPPED_STORES: skipped},
            )
        schema = database.schema
        metadata = _compiled_metadata(models, schema, spec.path)
        scoped = scoped_tables(metadata)
        audited = audited_tables(metadata)
        return cls(
            models=tuple(models),
            metadata=metadata,
            database=database,
            bootstrap=_bootstrap(schema, spec.path) if scoped or audited else None,
            scoped=scoped,
            scope_sources=_scope_sources(schema, scoped, spec.path) if scoped else {},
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
        """Return the bootstrap declaration, which *purpose* (``"migrations"``, ...) needs.

        Raises:
            ConfigError: When the store declares no scoped or audited table, so
                it has no guard to bootstrap, naming its section.
        """
        if self.bootstrap is None:
            raise ConfigError(f"{purpose} need scoped or audited tables; {self.path} declares none")
        return self.bootstrap

    def require_partitioned(self, model: type | str) -> ScopedTable:
        """The range-partitioned scoped table of ``model``, a model class or its table name.

        Raises:
            ConfigError: When ``model`` is not a range-partitioned scoped table
                of this store.
        """
        name = model if isinstance(model, str) else ModelDeclaration(model).table_name()
        table = self.scoped.partitioned(name)
        if table is None:
            raise ConfigError(
                f"{name!r} is not a range-partitioned scoped table of this application"
            )
        return table


def _compiled_metadata(models: Sequence[type], schema: SchemaConfig, path: str) -> MetaData:
    """A metadata holding *models* compiled under the store's naming convention and schema."""
    metadata = MetaData(
        naming_convention=configured_naming_convention(schema.naming_convention, path=path)
    )
    if schema.name is not None:
        metadata.info[SCHEMA_KEY] = _schema_name(schema.name, path)
    compile_all(*models, metadata=metadata)
    return metadata


def _schema_name(name: str, path: str) -> str:
    try:
        return schema_identifier(name)
    except ValueError as exc:
        raise ConfigError(f"{path}.schema.name: {exc}") from exc


def _bootstrap(schema: SchemaConfig, path: str) -> BootstrapConfig:
    name = require_schema_key(schema.name, path, "name")
    roles = require_schema_key(schema.roles, path, "roles")
    users = require_schema_key(schema.database_users, path, "database_users")
    groups = require_schema_key(schema.groups, path, "groups")
    version_tables = require_schema_key(schema.version_tables, path, "version_tables")
    config = BootstrapConfig(
        schema=name,
        roles=DatabaseRoles(owner=roles.owner, migrator=roles.migrator),
        database_users={
            user: _database_user(user, section, path) for user, section in users.items()
        },
        names=SchemaNames(
            guard=require_schema_key(schema.guard, path, "guard"),
            readers=groups.readers,
            writers=groups.writers,
            version_table=version_tables.structure,
            data_version_table=version_tables.data,
        ),
        auditor=schema.audit.reader,
        audit_retention_months=schema.audit.retention_months,
    )
    try:
        return config.validated()
    except ValueError as exc:
        raise ConfigError(f"{path}.schema: {exc}") from exc


def _database_user(user: str, section: SchemaUser, path: str) -> DatabaseUser:
    choices: tuple[Access, ...] = get_args(Access)
    access: Access | None = next((c for c in choices if c == section.access), None)
    if access is None:
        raise ConfigError(
            f"{path}.schema.database_users.{user}.access {section.access!r} "
            f"is not one of {', '.join(choices)}"
        )
    return DatabaseUser(login=section.login, access=access)


def _scope_sources(schema: SchemaConfig, scoped: ScopedTables, path: str) -> dict[str, str]:
    sources = require_schema_key(schema.scopes, path, "scopes")
    for scope, binding in sorted(sources.items()):
        if not _SCOPE_SOURCE.fullmatch(binding):
            raise ConfigError(
                f"{path}.schema.scopes.{scope} {binding!r} must be "
                "identity.<attribute> or request.<name>"
            )
    declared = sorted(scoped.declared_scopes)
    for scope in declared:
        if scope not in sources:
            raise ConfigError(f"{path}.schema.scopes.{scope} is missing")
    return {scope: sources[scope] for scope in declared}
