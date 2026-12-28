"""The single contract of a relational store section.

The API, the Celery worker and the streaming sinks read the same section shape
— at ``stores.<name>`` for a store whose backend is ``sqlalchemy``, or inline
in a sink — and build their engine through the same constructor. The pool
keys live under ``stores.<name>.pool``; each key left out takes the default
of the entry point's :class:`~loom.core.stores.profile.RuntimeProfile`.

The section follows the connection standard of :mod:`loom.core.connections`:
``url``, ``connect_timeout`` and ``read_timeout`` in seconds, ``pool.size``
and ``pool.timeout``; ``isolation_level`` pins the transaction isolation of
every connection. This module imports no driver: streaming resolves its
configuration without the SQLAlchemy extra installed.
"""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Self, TypeVar

import msgspec

from loom.core.config import ConfigContext, ConfigError
from loom.core.config.loader import convert_section
from loom.core.connections import AwsClientConfig, ConnectionPool, ConnectionSettings
from loom.core.connections.aws.config import RDS_IAM_USER
from loom.core.errors import InvalidValue
from loom.core.model.redaction import Dsn, RedactedMap, Secret
from loom.core.model.types import NonNegativeInt, PositiveInt
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.schema_names import schema_identifier
from loom.core.stores.catalog import SQLALCHEMY_BACKEND, StoreCatalog
from loom.core.stores.profile import PoolDefaults, RuntimeProfile

if TYPE_CHECKING:
    from loom.core.environment import Environment

EXTERNAL: Final = "external"

_ASYNCPG: Final = "postgresql+asyncpg"
_ASYNCPG_TIMEOUTS: Final = {"connect_timeout": "timeout", "read_timeout": "command_timeout"}
"""The standard timeouts, mapped to the asyncpg ``connect()`` argument each one sets."""
_LOGIN: Final = "the login is the URL's, or username and password"
_ISOLATION: Final = "stores.<name>.isolation_level decides the isolation"
_SECTION_ARGUMENTS: Final = MappingProxyType(
    {"user": _LOGIN, "password": _LOGIN, "isolation_level": _ISOLATION, "autocommit": _ISOLATION}
)
"""Driver ``connect()`` arguments another key of the section decides, with where each is set."""
_RDS_IAM_ARGUMENTS: Final = frozenset(
    {"dsn", "host", "port", "service", "ssl", "sslmode", "sslrootcert", "user"}
)
"""Refused with ``rds_iam``, as a ``connect_args`` key or a URL query parameter.

The token is signed for the URL's address and user, and the server is always verified.
"""


class IsolationLevel(StrEnum):
    """``stores.<name>.isolation_level``: the four ANSI levels, spelt as SQLAlchemy spells them.

    ``AUTOCOMMIT`` is not one: a store session is transactional.
    """

    SERIALIZABLE = "SERIALIZABLE"
    REPEATABLE_READ = "REPEATABLE READ"
    READ_COMMITTED = "READ COMMITTED"
    READ_UNCOMMITTED = "READ UNCOMMITTED"


class SchemaRoles(msgspec.Struct, kw_only=True, frozen=True, forbid_unknown_fields=True):
    """``stores.<name>.schema.roles``: the roles owning and migrating the schema."""

    owner: str
    migrator: str


class SchemaUser(msgspec.Struct, kw_only=True, frozen=True, forbid_unknown_fields=True):
    """One entry of ``stores.<name>.schema.database_users``.

    ``service`` names the service of ``services`` that logs in as this user.
    """

    login: bool
    access: str
    service: str | None = None


class SchemaGroups(msgspec.Struct, kw_only=True, frozen=True, forbid_unknown_fields=True):
    """``stores.<name>.schema.groups``: the reader and writer group roles."""

    readers: str
    writers: str


class SchemaVersionTables(msgspec.Struct, kw_only=True, frozen=True, forbid_unknown_fields=True):
    """``stores.<name>.schema.version_tables``: where structure and data migrations are recorded."""

    structure: str | None = None
    data: str


class _SchemaMigration(msgspec.Struct, kw_only=True, frozen=True, forbid_unknown_fields=True):
    """One entry of ``stores.<name>.schema.migrations``: an Alembic tree and its models."""

    name: str
    script_location: str
    version_table: str
    models: tuple[str, ...]


class AuditSchemaConfig(msgspec.Struct, kw_only=True, frozen=True, forbid_unknown_fields=True):
    """``stores.<name>.schema.audit``: the store's audit log.

    ``enabled: false`` removes the audit trigger from every marked table at the
    next deploy and keeps the history. ``retention_months`` is how long a
    monthly partition is kept; without it nothing is ever dropped. ``reader``
    names the role that reads the log, ``<schema>_auditor`` when absent.
    """

    enabled: bool = True
    retention_months: PositiveInt | None = None
    reader: str | None = None


class SchemaConfig(msgspec.Struct, kw_only=True, frozen=True, forbid_unknown_fields=True):
    """``stores.<name>.schema``: the one definition every reader of the section shares.

    Startup (``mode``, ``allow_unprotected_dialect``, ``scopes``, ``guard``),
    the migrations and the row-level-security tooling read it; every name is
    absent until the product writes it (``loom schema init``). An unknown key
    fails, naming it.

    ``migrations`` splits the structure migrations of a store without ``guard``
    into several Alembic trees, in the order written; ``version_tables`` then
    holds ``data`` alone.

    ``naming_convention`` is handed to the application's ``MetaData`` as
    SQLAlchemy's ``naming_convention``, keyed by ``pk``, ``fk``, ``uq``, ``ck``
    and ``ix``; absent, SQLAlchemy's default applies.
    """

    mode: Literal["create_all", "external"] = "create_all"
    allow_unprotected_dialect: bool = False
    name: str | None = None
    roles: SchemaRoles | None = None
    database_users: dict[str, SchemaUser] | None = None
    scopes: dict[str, str] | None = None
    guard: str | None = None
    groups: SchemaGroups | None = None
    version_tables: SchemaVersionTables | None = None
    naming_convention: dict[str, str] | None = None
    audit: AuditSchemaConfig = msgspec.field(default_factory=AuditSchemaConfig)
    migrations: tuple[_SchemaMigration, ...] | None = None

    def __post_init__(self) -> None:
        self._check_service_logins()
        if self.migrations is not None:
            self._check_migrations(self.migrations)

    def _check_service_logins(self) -> None:
        """Refuse a ``service`` two users name, or one on a user that cannot log in."""
        seen: set[str] = set()
        for user, declared in (self.database_users or {}).items():
            if declared.service is None:
                continue
            if not declared.login:
                raise InvalidValue(
                    f"database_users.{user} names a service, so it needs login: true"
                )
            if declared.service in seen:
                raise InvalidValue(f"database_users repeats the service of another user: {user}")
            seen.add(declared.service)

    @property
    def user_by_service(self) -> dict[str, str]:
        """The database user each service logs in as."""
        return {
            declared.service: user
            for user, declared in (self.database_users or {}).items()
            if declared.service is not None
        }

    def _check_migrations(self, migrations: tuple[_SchemaMigration, ...]) -> None:
        """Refuse groups that are none, share a name or a history, or sit next to a guard."""
        if not migrations:
            raise InvalidValue("migrations is empty: declare a group or remove the key")
        if self.guard is not None:
            raise InvalidValue("migrations applies to a store without guard")
        tables = self.version_tables
        if tables is not None and tables.structure is not None:
            raise InvalidValue(
                "migrations and version_tables.structure both declare the structure history: "
                "remove version_tables.structure"
            )
        names = [entry.name for entry in migrations]
        histories = [entry.version_table for entry in migrations]
        if tables is not None:
            histories.append(tables.data)
        for what, values in (("name", names), ("version table", histories)):
            repeated = sorted({value for value in values if values.count(value) > 1})
            if repeated:
                raise InvalidValue(f"migrations repeats a {what}: {', '.join(repeated)}")

    def validated_name(self, path: str) -> str | None:
        """The declared schema name, once Postgres would accept it; ``None`` when absent.

        Raises:
            ConfigError: When ``name`` is not a schema identifier, naming ``path``.
        """
        if self.name is None:
            return None
        try:
            return schema_identifier(self.name)
        except ValueError as exc:
            raise ConfigError(f"{path}.schema.name: {exc}") from exc


class PoolConfig(ConnectionPool, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """``stores.<name>.pool``: connection-pool keys; ``None`` means "not declared".

    Args:
        size: Connections kept open.
        max_overflow: Extra connections allowed under load.
        timeout: Seconds a caller waits for a free connection.
        recycle: Seconds after which a connection is replaced.
        pre_ping: Whether a connection is checked before it is handed out.
    """

    max_overflow: NonNegativeInt | None = None
    timeout: PositiveInt | None = None
    recycle: PositiveInt | None = None
    pre_ping: bool | None = None

    def resolve(self, profile: RuntimeProfile) -> PoolDefaults:
        """Return the effective pool: each declared key wins, the rest come from *profile*."""
        defaults = profile.pool
        return PoolDefaults(
            size=defaults.size if self.size is None else self.size,
            max_overflow=defaults.max_overflow if self.max_overflow is None else self.max_overflow,
            timeout_s=defaults.timeout_s if self.timeout is None else self.timeout,
            recycle_s=defaults.recycle_s if self.recycle is None else self.recycle,
            pre_ping=defaults.pre_ping if self.pre_ping is None else self.pre_ping,
        )


class DatabaseConfig(ConnectionSettings, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """A relational database section.

    A key outside this contract is refused, at the top level as in ``pool``
    and ``schema``: a store section holds one database, so a misspelt key
    fails at startup instead of being ignored. The address
    hides its password, and ``connect_args`` hides its secret-named values.
    ``username`` and ``password``, when set, win over credentials in the URL. In a
    served process, the user ``schema.database_users`` gives the service is the
    ``username`` (:meth:`as_served`).

    Args:
        url: SQLAlchemy async URL; never empty.
        username: Driver username. Wins over the one in ``url``.
        password: Driver password. Wins over the one in ``url`` and is never
            shown.
        echo: Log every statement.
        hide_parameters: Passed to SQLAlchemy's engine: bound parameters are left
            out of its error messages and logs unless this is ``False``.
        pool: Connection-pool keys; see :class:`PoolConfig`.
        connect_args: Passed to the driver's ``connect()`` as written. Secret
            names in it are hidden; ``user`` and ``password`` are refused, the
            login is the URL's or ``username``/``password``, and so are
            ``isolation_level`` and ``autocommit``, which ``isolation_level``
            decides.
        schema: Startup schema handling; see :class:`SchemaConfig`.
        connect_timeout: Seconds to establish a connection; ``postgresql+asyncpg``
            URLs only (asyncpg ``timeout``).
        read_timeout: Seconds a statement may run; ``postgresql+asyncpg`` URLs
            only (asyncpg ``command_timeout``).
        isolation_level: The transaction isolation of every connection; ``None``
            keeps the server's default. Written exactly as
            :class:`IsolationLevel` spells it, and kept by :meth:`with_url`.
        rds_iam: When present, even empty, every connection logs in with an RDS IAM
            token signed with these AWS client settings, and verifies the server's
            certificate and name; needs the ``aws`` extra. Kept by :meth:`with_url`.

    Raises:
        InvalidValue: When the URL is empty, a timeout is set for a URL that is
            not ``postgresql+asyncpg``, ``isolation_level`` is not an
            :class:`IsolationLevel`, ``connect_args`` sets an argument
            another key decides, or ``rds_iam`` is set with a password, without a
            username or a ``service`` in ``schema.database_users``, with a URL that is
            not ``postgresql+asyncpg``, or with an address, a user or a TLS setting in
            ``connect_args`` or the URL query.
            Surfaced as ``ConfigError``, naming the section, through :meth:`decode`.
    """

    _RETIRED_KEYS: ClassVar[Mapping[str, str]] = MappingProxyType(
        {
            "pool_pre_ping": "pool.pre_ping",
            "pool_size": "pool.size",
            "max_overflow": "pool.max_overflow",
            "pool_timeout": "pool.timeout",
            "pool_recycle": "pool.recycle",
        }
    )

    url: Dsn
    username: str | None = None
    password: Secret[str] | None = None
    echo: bool = False
    hide_parameters: bool = True
    pool: PoolConfig = msgspec.field(default_factory=PoolConfig)
    connect_args: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)
    schema: SchemaConfig = msgspec.field(default_factory=SchemaConfig)
    connect_timeout: PositiveInt | None = None
    read_timeout: PositiveInt | None = None
    isolation_level: IsolationLevel | None = None
    rds_iam: AwsClientConfig | None = None

    def __post_init__(self) -> None:
        self.require_text("url")
        decided = sorted(_SECTION_ARGUMENTS.keys() & set(self.connect_args))
        if decided:
            raise InvalidValue(
                "; ".join(f"connect_args sets {key}: {_SECTION_ARGUMENTS[key]}" for key in decided)
            )
        self._require_rds_iam_login()
        self._require_asyncpg_timeouts()
        self._require_isolation_level()

    def _require_rds_iam_login(self) -> None:
        """With ``rds_iam``, refuse a login, an address or a TLS setting it does not fit."""
        if self.rds_iam is None:
            return
        if not self._uses_asyncpg:
            raise InvalidValue(f"rds_iam applies to {_ASYNCPG} URLs only")
        if self.password is not None or self.url.carries_secret():
            raise InvalidValue(
                "rds_iam signs the password: remove password from the section and the URL"
            )
        if not (self.username or self.url.has_userinfo() or self.schema.user_by_service):
            raise InvalidValue(RDS_IAM_USER)
        written = _RDS_IAM_ARGUMENTS & (set(self.connect_args) | self.url.query_names())
        if written:
            raise InvalidValue(
                "rds_iam signs for the URL's address and user, and always verifies the server: "
                f"remove {', '.join(sorted(written))} from connect_args and the URL query"
            )

    def _require_isolation_level(self) -> None:
        """Hold ``isolation_level`` as an :class:`IsolationLevel`, refusing any other value."""
        if self.isolation_level is None:
            return
        try:
            level = IsolationLevel(self.isolation_level)
        except ValueError:
            written = str(self.isolation_level)
            refusal = f"isolation_level {written!r} is not one of {', '.join(IsolationLevel)}"
            if written.upper() == "AUTOCOMMIT":
                refusal += "; AUTOCOMMIT is refused because a store session is transactional"
            raise InvalidValue(refusal) from None
        msgspec.structs.force_setattr(self, "isolation_level", level)

    def _require_asyncpg_timeouts(self) -> None:
        """Refuse a standard timeout on a non-asyncpg URL or one ``connect_args`` also sets."""
        timeouts = self._asyncpg_timeouts()
        if not timeouts:
            return
        if not self._uses_asyncpg:
            declared = ", ".join(
                field for field in _ASYNCPG_TIMEOUTS if getattr(self, field) is not None
            )
            raise InvalidValue(
                f"{declared} applies to {_ASYNCPG} URLs only; "
                "set the driver's own timeout in connect_args"
            )
        clashes = sorted(set(timeouts) & set(self.connect_args))
        if clashes:
            raise InvalidValue(
                f"connect_args sets {', '.join(clashes)}, which connect_timeout and "
                "read_timeout decide; set each timeout in one place"
            )

    def client_options(self) -> dict[str, Any]:
        """Return the driver's ``connect()`` arguments: ``connect_args`` plus the section's own.

        Only asyncpg takes the timeouts, as ``timeout`` and ``command_timeout``;
        any other driver keeps its own option names, set in ``connect_args``.
        ``rds_iam`` adds ``ssl``, so the driver verifies the server.
        Entries are returned as stored. The session manager reveals them.
        """
        options = {str(key): value for key, value in self.connect_args.items()}
        options.update(self._asyncpg_timeouts())
        if self.rds_iam is not None:
            options["ssl"] = "verify-full"
        return options

    @property
    def backend_name(self) -> str:
        """The URL's database without its driver: ``postgresql`` for ``postgresql+asyncpg``."""
        return self.url.scheme.partition("+")[0]

    def with_url(self, url: str) -> Self:
        """This section at *url*, as another database login of the store connects.

        ``username`` and ``password`` are cleared, so the credentials are
        *url*'s; every other key, the driver arguments and timeouts included,
        is kept. With ``rds_iam`` the new login uses a token too, so *url* names
        its user and holds no password.

        Raises:
            InvalidValue: As the constructor, for the new URL.
        """
        section = msgspec.structs.replace(self, url=Dsn(url), username=None, password=None)
        if section.rds_iam is not None and not section.url.has_userinfo():
            raise InvalidValue(RDS_IAM_USER)
        return section

    def as_served(self, service: str | None, path: str) -> Self:
        """This section with the ``username`` *service* logs in as.

        Itself without *service*, or when no user of ``schema.database_users``
        names a service.

        Raises:
            ConfigError: When ``username`` or a URL query ``user`` or ``password``
                is also written, or no user names *service*, naming *path*.
        """
        users = self.schema.user_by_service
        if service is None or not users:
            return self
        if self.username is not None:
            raise ConfigError(
                f"{path}.username and {path}.schema.database_users both decide the login: "
                "remove username"
            )
        if {"user", "password"} & self.url.query_names():
            raise ConfigError(f"{path}.url sets user or password in its query: remove them")
        if service not in users:
            raise ConfigError(
                f"{path}.schema.database_users declares no user for service {service!r}"
            )
        return msgspec.structs.replace(self, username=users[service])

    @property
    def _uses_asyncpg(self) -> bool:
        """Whether the URL names the asyncpg driver."""
        return self.url.scheme.lower() == _ASYNCPG

    def _asyncpg_timeouts(self) -> dict[str, int]:
        """Return the declared standard timeouts under their asyncpg argument names."""
        return {
            argument: value
            for field, argument in _ASYNCPG_TIMEOUTS.items()
            if (value := getattr(self, field)) is not None
        }

    @classmethod
    def decode(cls, data: Mapping[str, Any], *, path: str, environment: Environment | None) -> Self:
        """Decode a resolved relational store mapping read from *path*.

        Args:
            data: The section as plain data, interpolations already resolved.
            path: Dotted path the section was read from; error messages name keys under it.
            environment: The environment the configuration serves (see
                :func:`~loom.core.config.convert.convert_config`).

        Raises:
            ConfigError: When a retired flat pool key is present (naming its
                ``pool`` replacement), a key is unknown, a value is out of range
                or not one of the key's choices, the URL is empty or a timeout
                does not apply to the URL's driver.
        """
        cls.reject_retired(data, path)
        return convert_section(dict(data), path, cls, environment=environment)

    @classmethod
    def load(
        cls, ctx: ConfigContext, store: str, *, installed: InstalledEntryPoints | None = None
    ) -> Self:
        """Read and decode the relational section of the store *store* of *ctx*.

        For a caller outside a composition; a composition decodes the store of
        its own catalog with :meth:`~loom.core.stores.catalog.StoreSpec.decode`.

        Args:
            ctx: The application configuration.
            store: Key of the store, declared under ``stores.<store>``.
            installed: The entry points plugins resolve from; read from the environment when
                omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
                An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
                store plugins and check sets are entry points too and are not added.
                Each call without it reads the environment: a process that calls this
                repeatedly, such as a warm Lambda, reads once and passes ``installed``.

        Raises:
            ConfigError: When the catalog does not load, the store is not
                declared, its backend is not ``sqlalchemy``, or its section
                fails :meth:`decode`.
        """
        if installed is None:
            installed = InstalledEntryPoints.read()
        spec = StoreCatalog.from_config(ctx, installed=installed).require(
            store, backend=SQLALCHEMY_BACKEND, purpose="a relational database"
        )
        return spec.decode(cls)


_T = TypeVar("_T")


def require_schema_key(value: _T | None, path: str, key: str) -> _T:
    """Return *value*, the ``schema.<key>`` of the store at *path*, which a row-scoped model needs.

    Raises:
        ConfigError: When it is not declared, naming the key and how to write it.
    """
    if value is None:
        raise ConfigError(
            f"{path}.schema.{key} is required when a model is RowScoped: "
            "run `loom schema init <schema>` to write the derived names"
        )
    return value


__all__ = [
    "EXTERNAL",
    "DatabaseConfig",
    "IsolationLevel",
    "PoolConfig",
    "SchemaConfig",
    "SchemaGroups",
    "SchemaRoles",
    "SchemaUser",
    "SchemaVersionTables",
    "require_schema_key",
]
