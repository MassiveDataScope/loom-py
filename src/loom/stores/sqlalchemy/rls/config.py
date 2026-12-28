"""Declaration of the database users, names and schema one application bootstraps."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Literal, get_args

from loom.core.config import ConfigError
from loom.core.errors import InvalidValue
from loom.core.model.privilege import Privilege
from loom.core.schema_names import SchemaNames, schema_identifier, sql_identifier
from loom.core.stores.database import SchemaConfig, SchemaUser, require_schema_key

Access = Literal["read", "write", "bypass", "read_all", "write_all"]

VERSION_TABLE_PRIVILEGES: Final = ("SELECT",)
MAX_GUARD_LENGTH: Final = 58
MAX_VERSION_TABLE_LENGTH: Final = 59
POSTGRES_SCRAM_ITERATIONS: Final = 4096


@dataclass(frozen=True, slots=True)
class AccessGrants:
    """The privileges one access holds on each kind of relation of the schema.

    ``version_table`` is what it holds on the structure version table and
    ``tables`` what it holds on every other table.
    """

    tables: tuple[str, ...]
    sequences: tuple[str, ...]
    version_table: tuple[str, ...] = VERSION_TABLE_PRIVILEGES


ALL_ROWS_GRANTS: Final[Mapping[Access, AccessGrants]] = {
    "read_all": AccessGrants(tables=(Privilege.SELECT.value,), sequences=()),
    "write_all": AccessGrants(
        tables=tuple(privilege.value for privilege in Privilege),
        sequences=("USAGE", "UPDATE"),
    ),
}


@dataclass(frozen=True, slots=True)
class DatabaseRoles:
    """The two database roles every scoped schema needs; unrelated to RBAC roles."""

    owner: str
    migrator: str


@dataclass(frozen=True, slots=True)
class DatabaseUser:
    """A database user the product declares, with how far it may reach."""

    login: bool
    access: Access

    @property
    def reaches_all_rows(self) -> bool:
        """Whether the user reads every row without a guard: ``read_all`` or ``write_all``."""
        return self.access in ALL_ROWS_GRANTS

    @classmethod
    def from_section(cls, user: str, section: SchemaUser, path: str) -> DatabaseUser:
        """The database user ``section`` declares.

        Raises:
            ConfigError: When ``access`` is not one of the declared choices.
        """
        choices: tuple[Access, ...] = get_args(Access)
        access: Access | None = next(
            (choice for choice in choices if choice == section.access), None
        )
        if access is None:
            raise ConfigError(
                f"{path}.schema.database_users.{user}.access {section.access!r} "
                f"is not one of {', '.join(choices)}"
            )
        return cls(login=section.login, access=access)


@dataclass(frozen=True, slots=True)
class BootstrapConfig:
    """Everything the bootstrap applies for one application schema; no name has a default.

    ``revoke_public`` revokes every ``PUBLIC`` privilege on the ``public``
    schema; it is opt-in because that schema belongs to the whole database.
    ``scram_iterations`` is the PBKDF2 iteration count of every password
    verifier; it defaults to Postgres' own ``scram_iterations`` (4096) and may
    only be raised. ``auditor`` names the role that reads the audit log
    (``<schema>_auditor`` when not declared) and ``audit_retention_months`` is
    how long its partitions are kept; without one nothing is ever dropped.
    ``group_version_tables`` are the structure version tables of ``schema.migrations``,
    empty without it; ``names.version_table`` is then the first group's.
    """

    schema: str
    roles: DatabaseRoles
    database_users: Mapping[str, DatabaseUser]
    names: SchemaNames
    revoke_public: bool = False
    scram_iterations: int = POSTGRES_SCRAM_ITERATIONS
    auditor: str | None = None
    audit_retention_months: int | None = None
    group_version_tables: tuple[str, ...] = ()

    @classmethod
    def from_schema_config(cls, schema: SchemaConfig, path: str) -> BootstrapConfig:
        """The declaration of ``schema``, with or without a guard, validated.

        Raises:
            ConfigError: When a required key is missing or a declared name is invalid.
        """
        name = require_schema_key(schema.name, path, "name")
        roles = require_schema_key(schema.roles, path, "roles")
        users = require_schema_key(schema.database_users, path, "database_users")
        groups = require_schema_key(schema.groups, path, "groups")
        version_tables = require_schema_key(schema.version_tables, path, "version_tables")
        grouped = tuple(entry.version_table for entry in schema.migrations or ())
        structure = version_tables.structure or next(iter(grouped), None)
        if structure is None:
            raise ConfigError(
                f"{path}.schema declares neither migrations nor version_tables.structure: write one"
            )
        config = cls(
            schema=name,
            roles=DatabaseRoles(owner=roles.owner, migrator=roles.migrator),
            database_users={
                user: DatabaseUser.from_section(user, section, path)
                for user, section in users.items()
            },
            names=SchemaNames(
                guard=schema.guard,
                readers=groups.readers,
                writers=groups.writers,
                version_table=structure,
                data_version_table=version_tables.data,
            ),
            auditor=schema.audit.reader,
            audit_retention_months=schema.audit.retention_months,
            group_version_tables=grouped,
        )
        try:
            return config.validated()
        except ValueError as exc:
            raise ConfigError(f"{path}.schema: {exc}") from exc

    @property
    def structure_version_tables(self) -> tuple[str, ...]:
        """The version table of each structure tree: one per migration group, else one."""
        return self.group_version_tables or (self.names.version_table,)

    @property
    def is_guarded(self) -> bool:
        """Whether a guard protects the schema's tables; else its owner does, with plain SQL."""
        return self.names.guard is not None

    def require_guard(self) -> str:
        """The guard's schema, which a bootstrap and every guard call need.

        Raises:
            ConfigError: When the schema declares no ``schema.guard``.
        """
        if self.names.guard is None:
            raise ConfigError(
                f"schema {self.schema!r} declares no schema.guard, which this operation needs: "
                "declare schema.guard"
            )
        return self.names.guard

    @property
    def auditor_role(self) -> str:
        """The role that reads the audit log: the declared one or ``<schema>_auditor``."""
        return self.auditor or f"{self.schema}_auditor"

    @property
    def role_names(self) -> tuple[str, ...]:
        """Every database role the bootstrap creates."""
        return (
            self.roles.owner,
            self.roles.migrator,
            self.names.readers,
            self.names.writers,
            self.auditor_role,
            *self.database_users,
        )

    def groups_of(self, access: Access) -> tuple[str, ...]:
        """The schema groups a user of ``access`` is a member of; none for the other accesses."""
        readers, writers = self.names.readers, self.names.writers
        by_access: Mapping[Access, tuple[str, ...]] = {
            "read": (readers,),
            "write": (readers, writers),
        }
        return by_access.get(access, ())

    @property
    def login_roles(self) -> tuple[str, ...]:
        """The roles that log in: the migrator and each database user with a login."""
        users = (name for name, spec in self.database_users.items() if spec.login)
        return (self.roles.migrator, *users)

    @property
    def bypass_users(self) -> tuple[str, ...]:
        """The declared users with ``access="bypass"``, in declaration order."""
        return tuple(name for name, spec in self.database_users.items() if spec.access == "bypass")

    @property
    def all_rows_users(self) -> Mapping[str, Access]:
        """The access of each ``read_all`` or ``write_all`` user, in declaration order."""
        return {
            name: spec.access for name, spec in self.database_users.items() if spec.reaches_all_rows
        }

    def validated(self) -> BootstrapConfig:
        """Return ``self`` after checking every name Postgres will see.

        Raises:
            InvalidValue: Naming the first identifier Postgres would fold,
                truncate or resolve to something else, two roles sharing a name, or a
                ``read_all`` or ``write_all`` user next to a guard.
        """
        self._check_names()
        self._check_settings()
        self._check_accesses()
        return self

    def _check_accesses(self) -> None:
        """A guard's schema declares no ``read_all`` or ``write_all`` user."""
        users = sorted(self.all_rows_users)
        if self.is_guarded and users:
            raise InvalidValue(
                f"database_users {', '.join(users)} declare access read_all or write_all, "
                "which only a store without schema.guard takes; with a guard declare "
                'access: "bypass"'
            )

    def _check_names(self) -> None:
        """Every identifier is one Postgres keeps as written, and the roles are distinct."""
        schema_identifier(self.schema)
        if self.names.guard is not None:
            sql_identifier(self.names.guard, max_length=MAX_GUARD_LENGTH)
        for table in (*self.structure_version_tables, self.names.data_version_table):
            sql_identifier(table, max_length=MAX_VERSION_TABLE_LENGTH)
        roles = self.role_names
        for name in roles:
            sql_identifier(name)
        repeated = sorted({name for name in roles if roles.count(name) > 1})
        if repeated:
            raise InvalidValue(f"database roles must have distinct names; repeated: {repeated}")

    def _check_settings(self) -> None:
        """The retention, the version tables and the SCRAM iterations are usable."""
        if self.audit_retention_months is not None and self.audit_retention_months < 1:
            raise InvalidValue("audit retention_months must be at least 1")
        if self.names.version_table == self.names.data_version_table:
            raise InvalidValue("the structural and the data version tables must differ")
        if self.scram_iterations < POSTGRES_SCRAM_ITERATIONS:
            raise InvalidValue(f"scram_iterations must be at least {POSTGRES_SCRAM_ITERATIONS}")

    def document(self) -> dict[str, object]:
        """The bound JSON document the guard's ``configure`` consumes.

        Raises:
            ConfigError: When the schema declares no ``schema.guard``.
        """
        self.require_guard()
        return {
            "app_schema": self.schema,
            "owner_role": self.roles.owner,
            "migrator_role": self.roles.migrator,
            "readers_role": self.names.readers,
            "writers_role": self.names.writers,
            "users": [
                {"name": name, "login": spec.login, "access": spec.access}
                for name, spec in self.database_users.items()
            ],
            "revoke_public": self.revoke_public,
            "version_table": self.names.version_table,
            "data_version_table": self.names.data_version_table,
            "auditor_role": self.auditor_role,
            "retention_months": self.audit_retention_months,
        }
