"""Load one store schema from its configuration for Alembic and the schema tools.

``StoreSchema.from_config`` is the single entry point the Alembic environment, the
command line and the schema tools share: it loads the files given, in order, the
way the application's runtime loads them, discovers the models the same way the
server does, compiles them into a ``MetaData`` owned by the returned
``StoreSchema`` and builds the bootstrap declaration from one store's
section, ``stores.default`` unless another is named. Only that store's models
are compiled. A missing key raises ``ConfigError`` naming it; nothing is defaulted.
"""

from __future__ import annotations

import logging
import os
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import get_args

from sqlalchemy import MetaData

from loom.connections.resolvers import with_built_in_resolvers
from loom.core.config import ConfigError, ConfigSection
from loom.core.config.application import AppConfig, LoadedConfig
from loom.core.discovery.scanner import PackageScanner
from loom.core.locator import add_code_path
from loom.core.model.audited import AuditedTables
from loom.core.model.scoped import ScopedTables, declared_scopes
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

_log = logging.getLogger(__name__)

_SCOPE_SOURCE = re.compile(r"^(identity|request)\.[A-Za-z_]\w*$")


@dataclass(frozen=True, slots=True)
class StoreSchema:
    """One store schema: its models compiled into their own metadata and its declarations.

    Attributes:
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
            bootstrap=_bootstrap(schema, spec.path) if cls._needs_guard(scoped, audited) else None,
            scoped=scoped,
            scope_sources=_scope_sources(schema, scoped, spec.path) if scoped else {},
            store=store,
            audited=audited,
        )

    @staticmethod
    def _needs_guard(scoped: ScopedTables, audited: AuditedTables) -> bool:
        return bool(scoped or audited)

    @property
    def is_guarded(self) -> bool:
        """Whether the store needs the guard: it declares scoped or audited tables."""
        return self._needs_guard(self.scoped, self.audited)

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
            ConfigError: When the store declares no schema name, roles or
                database users, naming its section.
        """
        if self.bootstrap is None:
            raise ConfigError(
                f"{purpose} need {self.path}.schema.name, roles and database_users "
                "in the configuration"
            )
        return self.bootstrap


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
    declared = sorted(declared_scopes(scoped))
    for scope in declared:
        if scope not in sources:
            raise ConfigError(f"{path}.schema.scopes.{scope} is missing")
    return {scope: sources[scope] for scope in declared}
