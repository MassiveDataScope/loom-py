"""Postgres fixtures for the row-scoped schema integration tests.

Every test gets its own database, so bootstraps, guards and event triggers
never leak between tests. A guard's event triggers fire on every DDL of their
database, so a database shared by many bootstraps makes each one slower than
the last. Only a module fixture that bootstraps once, for tests that read it,
uses ``module_database_uri``.

The ``scoped_database`` factory applies a ``BootstrapConfig`` for one schema
and returns the connection URLs of the users that bootstrap created, so tests
connect exactly as the product would.
"""

from __future__ import annotations

import asyncio
import os
import secrets
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterator, Mapping
from contextlib import AbstractContextManager, asynccontextmanager, contextmanager
from dataclasses import dataclass, field, replace
from datetime import date
from pathlib import Path
from textwrap import indent
from types import ModuleType
from typing import TYPE_CHECKING, Any, Protocol, cast

import pytest
import yaml
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import Connection, Engine, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from loom.composition import Application, Project
from loom.core.authz import Decision, ElevableScope, Grant, Permission, Role, RoleCatalog, Scope
from loom.core.authz.elevation import ElevationFrame, ElevationSink
from loom.core.identity import Identity, IdentityContext
from loom.core.model.introspection import ModelDeclaration
from loom.core.model.redaction import Dsn
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.database import DatabaseConfig
from loom.core.use_case.invoker import AppInvoker
from loom.stores.sqlalchemy.alembic import AlembicAttribute, StoreSchema
from loom.stores.sqlalchemy.migrations import ENV_TEMPLATE_PATH, alembic_config
from loom.stores.sqlalchemy.rls import (
    DatabaseRoles,
    DeferredScopedSettings,
    PartitionRun,
    register_scope_source,
)
from loom.stores.sqlalchemy.rls.findings import Finding
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS, GuardRevisions
from loom.stores.sqlalchemy.rls.schema_review import SchemaReview
from loom.stores.sqlalchemy.rls.sources import clear_scope_sources
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make
from tests.helpers.elevation import sink_for
from tests.helpers.installed import LoadedEntryPoint
from tests.helpers.persistence import open_session_manager_at
from tests.integration.agnosticism import devices, notes, rosters

if TYPE_CHECKING:
    from tests.integration.rls.test_two_stores_composed import TwoStores

URI_ENV_VAR = "LOOM_PG_IT_URI"
URI_ENV_VAR_B = "LOOM_PG_IT_URI_B"
FIXTURE_USERS = {"ro": "read", "rw": "write", "ops": "bypass"}
COMPOSE_COMMAND = "docker compose -f docker-compose.local.yaml up -d postgres"
COMPOSE_COMMAND_B = "docker compose -f docker-compose.local.yaml up -d postgres-b"
BACKEND_PID = text("SELECT pg_backend_pid()")


@dataclass(frozen=True, slots=True)
class UserConnection:
    """Run one-shot SQL with the database credentials in the URL."""

    url: str

    async def scalar(self, sql: str, **params: Any) -> Any:
        """Return the first column of the first row, or None if there are no rows."""
        async with self._engine() as engine, engine.connect() as conn:
            return (await conn.execute(text(sql), params)).scalar()

    async def scalars(self, sql: str, **params: Any) -> tuple[Any, ...]:
        """Return the first column of every row."""
        async with self._engine() as engine, engine.connect() as conn:
            return tuple((await conn.execute(text(sql), params)).scalars())

    async def mappings(self, sql: str, **params: Any) -> list[dict[str, Any]]:
        """Return every row as a column-name mapping."""
        async with self._engine() as engine, engine.connect() as conn:
            return [dict(row) for row in (await conn.execute(text(sql), params)).mappings()]

    async def execute(self, *statements: str) -> None:
        """Run statements in one transaction, committed when all succeed."""
        async with self._engine() as engine, engine.begin() as conn:
            for statement in statements:
                await conn.execute(text(statement))

    async def execute_autocommit(self, *statements: str) -> None:
        """Run statements outside a transaction, as database and role DDL requires."""
        async with self._engine("AUTOCOMMIT") as engine, engine.connect() as conn:
            for statement in statements:
                await conn.execute(text(statement))

    async def problem(self) -> str | None:
        """Return a description of a failed connection probe, or None on success."""
        try:
            await self.execute("SELECT 1")
        except Exception as exc:
            return f"{type(exc).__name__}: {exc}"
        return None

    @asynccontextmanager
    async def _engine(self, isolation_level: str | None = None) -> AsyncIterator[AsyncEngine]:
        engine = create_async_engine(self.url, poolclass=NullPool, isolation_level=isolation_level)
        try:
            yield engine
        finally:
            await engine.dispose()


def _admin_uri(env_var: str, compose_command: str) -> str:
    """The admin URI in *env_var*, or skip naming how to start that server."""
    uri = os.environ.get(env_var)
    if not uri:
        pytest.skip(f"{env_var} is not set; start Postgres with `{compose_command}` and export it")
    problem = asyncio.run(make(UserConnection, url=uri).problem())
    if problem is not None:
        pytest.skip(
            f"Postgres at ${env_var} is not reachable ({problem});"
            f" start it with `{compose_command}`"
        )
    return uri


def _fresh_database(admin_uri: str, created_roles: set[str]) -> Iterator[str]:
    """Create a database on the server of *admin_uri*; drop it and *created_roles* after."""
    admin = make(UserConnection, url=admin_uri)
    name = f"loom_rls_{secrets.token_hex(4)}"
    asyncio.run(admin.execute_autocommit(f'CREATE DATABASE "{name}"'))
    uri = make_url(admin_uri).set(database=name).render_as_string(hide_password=False)
    try:
        yield uri
    finally:
        asyncio.run(admin.execute_autocommit(f'DROP DATABASE "{name}" WITH (FORCE)'))
        # Every bootstrap also claims ``<schema>_auditor``; derive it from the owner role.
        auditors = {
            role.removesuffix("_owner") + "_auditor"
            for role in created_roles
            if role.endswith("_owner")
        }
        drops = tuple(f'DROP ROLE IF EXISTS "{role}"' for role in sorted(created_roles | auditors))
        if drops:
            asyncio.run(admin.execute_autocommit(*drops))


@pytest.fixture(scope="session")
def pg_admin_uri() -> str:
    return _admin_uri(URI_ENV_VAR, COMPOSE_COMMAND)


@pytest.fixture(scope="session")
def pg_admin_uri_b() -> str:
    """The second, independent Postgres server: two stores on separate servers (ADR 0008)."""
    return _admin_uri(URI_ENV_VAR_B, COMPOSE_COMMAND_B)


@pytest.fixture
def created_roles() -> set[str]:
    """Roles are cluster-wide: every role a test creates is dropped after its database."""
    return set()


@pytest.fixture
def created_roles_b() -> set[str]:
    """The roles a test creates on server B, whose cluster is not server A's."""
    return set()


@pytest.fixture
def database_uri(pg_admin_uri: str, created_roles: set[str]) -> Iterator[str]:
    """The test's own database on server A; dropped with its roles after the test."""
    yield from _fresh_database(pg_admin_uri, created_roles)


@pytest.fixture
def database_uri_b(pg_admin_uri_b: str, created_roles_b: set[str]) -> Iterator[str]:
    """The test's own database on server B; dropped with its roles after the test."""
    yield from _fresh_database(pg_admin_uri_b, created_roles_b)


@pytest.fixture(scope="module")
def module_created_roles() -> set[str]:
    """The roles a module fixture creates, dropped after the module's database."""
    return set()


@pytest.fixture(scope="module")
def module_database_uri(pg_admin_uri: str, module_created_roles: set[str]) -> Iterator[str]:
    """One database for a module fixture that bootstraps once for every test of its module."""
    yield from _fresh_database(pg_admin_uri, module_created_roles)


@dataclass(frozen=True, slots=True)
class ScopedDatabase:
    """Connection URLs produced by one bootstrap, one per database user."""

    schema: str
    superuser: str
    migrator: str
    read: str
    write: str
    bypass: str
    read_all: str = ""
    write_all: str = ""

    @property
    def read_all_user(self) -> UserConnection:
        return make(UserConnection, url=self.read_all)

    @property
    def write_all_user(self) -> UserConnection:
        return make(UserConnection, url=self.write_all)

    @property
    def read_user(self) -> UserConnection:
        return make(UserConnection, url=self.read)

    @property
    def write_user(self) -> UserConnection:
        return make(UserConnection, url=self.write)

    @property
    def bypass_user(self) -> UserConnection:
        return make(UserConnection, url=self.bypass)

    @property
    def migrator_user(self) -> UserConnection:
        return make(UserConnection, url=self.migrator)

    @property
    def superuser_user(self) -> UserConnection:
        return make(UserConnection, url=self.superuser)

    def as_user(self, user: str, password: str) -> str:
        return (
            make_url(self.superuser)
            .set(username=user, password=password)
            .render_as_string(hide_password=False)
        )


BootstrapFactory = Callable[..., Coroutine[Any, Any, ScopedDatabase]]


@pytest.fixture
def scoped_database(database_uri: str, created_roles: set[str]) -> BootstrapFactory:
    """Apply a product bootstrap for ``schema`` and return its user URLs."""
    return bootstrap_factory(database_uri, created_roles)


@pytest.fixture
def scoped_database_b(database_uri_b: str, created_roles_b: set[str]) -> BootstrapFactory:
    """:func:`scoped_database` on server B."""
    return bootstrap_factory(database_uri_b, created_roles_b)


def bootstrap_factory(database_uri: str, created_roles: set[str]) -> BootstrapFactory:
    """The factory applying a bootstrap in *database_uri*, recording its roles.

    The factory imports the bootstrap API lazily so this module stays
    importable while the mechanism is still red.
    """

    async def factory(
        schema: str, *, revisions: GuardRevisions = GUARD_REVISIONS, **options: Any
    ) -> ScopedDatabase:
        from loom.stores.sqlalchemy.rls import (
            BootstrapConfig,
            DatabaseRoles,
            DatabaseUser,
            GuardBootstrap,
            SchemaNames,
        )

        passwords = {
            role: secrets.token_urlsafe(12)
            for role in (
                f"{schema}_migrator",
                f"{schema}_ro",
                f"{schema}_rw",
                f"{schema}_ops",
            )
        }
        config = BootstrapConfig(
            schema=schema,
            roles=DatabaseRoles(owner=f"{schema}_owner", migrator=f"{schema}_migrator"),
            database_users={
                f"{schema}_ro": DatabaseUser(login=True, access="read"),
                f"{schema}_rw": DatabaseUser(login=True, access="write"),
                f"{schema}_ops": DatabaseUser(login=True, access="bypass"),
            },
            names=options.pop("names", SchemaNames.derived(schema)),
            **options,
        )
        created_roles.update(
            {
                f"{schema}_owner",
                f"{schema}_readers",
                f"{schema}_writers",
                f"{schema}_auditor",
                *passwords,
            }
        )
        await make(GuardBootstrap, config=config, revisions=revisions).apply(
            make(DatabaseConfig, url=Dsn(database_uri)), passwords
        )
        base = ScopedDatabase(
            schema=schema,
            superuser=database_uri,
            migrator="",
            read="",
            write="",
            bypass="",
        )
        return ScopedDatabase(
            schema=schema,
            superuser=database_uri,
            migrator=base.as_user(f"{schema}_migrator", passwords[f"{schema}_migrator"]),
            read=base.as_user(f"{schema}_ro", passwords[f"{schema}_ro"]),
            write=base.as_user(f"{schema}_rw", passwords[f"{schema}_rw"]),
            bypass=base.as_user(f"{schema}_ops", passwords[f"{schema}_ops"]),
        )

    return factory


@pytest.fixture
async def admin_connection(database_uri: str) -> AsyncIterator[Any]:
    engine = create_async_engine(database_uri, poolclass=NullPool)
    try:
        async with engine.connect() as conn:
            yield conn
    finally:
        await engine.dispose()


def application_for(
    product: ModuleType,
    database: ScopedDatabase,
    tmp_path: Path,
    *,
    schema: str | None = None,
    store: StoreKey = DEFAULT_STORE,
) -> StoreSchema:
    """Load a synthetic product as *store*'s ``StoreSchema`` from a generated configuration file."""
    name = schema or product.SCHEMA
    config = {
        "app": {
            "name": name,
            "packages": [product.__name__],
        },
        "stores": {
            store: {
                "backend": "sqlalchemy",
                "url": database.write,
                "schema": {
                    "mode": "external",
                    "name": name,
                    "roles": {"owner": f"{name}_owner", "migrator": f"{name}_migrator"},
                    "database_users": {
                        f"{name}_{suffix}": {"login": True, "access": access}
                        for suffix, access in FIXTURE_USERS.items()
                    },
                    "scopes": dict(product.SCOPE_BINDINGS),
                    "guard": f"loom_guard_{name}",
                    "groups": {"readers": f"{name}_readers", "writers": f"{name}_writers"},
                    "version_tables": {
                        "structure": "alembic_version",
                        "data": "alembic_version_data",
                    },
                    "naming_convention": getattr(product, "NAMING_CONVENTION", None),
                },
            }
        },
    }
    path = tmp_path / f"{name}.yaml"
    path.write_text(yaml.safe_dump(config))
    return StoreSchema.from_config(str(path), store=store)


def store_section(
    database: ScopedDatabase, scopes: Mapping[str, str], *, url: str | None = None
) -> dict[str, Any]:
    """The ``stores.<key>`` section serving *database*'s external schema, as its write user."""
    return {
        "backend": "sqlalchemy",
        "url": url or database.write,
        "schema": {
            "mode": "external",
            "scopes": dict(scopes),
            "guard": f"loom_guard_{database.schema}",
        },
    }


AUDIT = StoreKey("audit")
StoreFactory = Callable[[StoreKey, ModuleType, str], Awaitable[ScopedDatabase]]


@pytest.fixture
def create_store(
    scoped_database: BootstrapFactory, scoped_database_b: BootstrapFactory, tmp_path: Path
) -> StoreFactory:
    """Bootstrap *schema* on the server of store *server* and create *product*'s tables there.

    ``default`` lives on server A and ``audit`` on server B; the tables are
    those of the store *product*'s models belong to.
    """
    servers = {DEFAULT_STORE: scoped_database, AUDIT: scoped_database_b}

    async def create(server: StoreKey, product: ModuleType, schema: str) -> ScopedDatabase:
        database = await servers[server](schema)
        store = make(ModelDeclaration, model=product.MODELS[0]).store
        application = application_for(product, database, tmp_path, schema=schema, store=store)
        await application.create_tables(database.migrator)
        return database

    return create


U1 = "11111111-1111-1111-1111-111111111111"
U2 = "22222222-2222-2222-2222-222222222222"
MANAGE = Permission("members.manage")
CATALOG = RoleCatalog((MANAGE,), (Role("admin", (MANAGE,)),))
FLAG = "SELECT coalesce(current_setting('loom.scope.editor.any', true), '')"
OWNER_SETTING = "SELECT coalesce(current_setting('loom.scope.owner', true), '')"
DECISION = make(
    Decision,
    is_allowed=True,
    grant=make(Grant, subject=U1, role="admin", scope=Scope.from_segments(U1)),
)


@dataclass
class NotesPolicy:
    """The authorization policy of the ``notes`` schema: ``editor`` elevates with ``MANAGE``."""

    catalog: RoleCatalog = CATALOG
    delegate: Permission = MANAGE
    elevations: dict[str, Permission] = field(default_factory=lambda: {"editor": MANAGE})


@pytest.fixture
def notes_policy() -> NotesPolicy:
    return make(NotesPolicy)


@pytest.fixture
def notes_installed(
    installed: InstalledEntryPoints, notes_policy: NotesPolicy
) -> InstalledEntryPoints:
    return LoadedEntryPoint.with_authz(installed, notes_policy)


@pytest.fixture
def notes_editor_scope(notes_policy: NotesPolicy) -> ElevableScope:
    """The editor scope and policy used to authorize the notes flows."""
    return make(ElevableScope, scope="editor", policy=notes_policy)


@pytest.fixture
def notes_wiring() -> Iterator[None]:
    """Register the editor scope source for one test."""
    clear_scope_sources()
    register_scope_source("editor", lambda: "ana")
    try:
        yield
    finally:
        clear_scope_sources()


async def seed_notes(bypass_url: str) -> None:
    """Insert ana's and bob's notes for ``U1`` and zoe's for ``U2``."""
    await make(UserConnection, url=bypass_url).execute(
        "INSERT INTO notes (owner_id, editor, body) VALUES "
        f"('{U1}', 'ana', 'a'), ('{U1}', 'bob', 'b'), ('{U2}', 'zoe', 'z')"
    )


_SCRIPT_TEMPLATE = '''"""${message}"""

from alembic import op
import sqlalchemy as sa
${imports if imports else ""}

revision = ${repr(up_revision)}
down_revision = ${repr(down_revision)}
branch_labels = ${repr(branch_labels)}
depends_on = ${repr(depends_on)}


def upgrade() -> None:
    ${upgrades if upgrades else "pass"}


def downgrade() -> None:
    ${downgrades if downgrades else "pass"}
'''


_DATA_ENV = """from loom.stores.sqlalchemy.migrations import RevisionKind, RevisionLine

RevisionLine.run_alembic_env(kind=RevisionKind.DATA)
"""


class Trees:
    """One structural and one data script location sharing loom's environment."""

    def __init__(self, root: Path, schema: StoreSchema) -> None:
        self.structural = root / "alembic"
        self.data = self.structural / "data"
        self.application = schema
        envs = ((self.structural, ENV_TEMPLATE_PATH.read_text()), (self.data, _DATA_ENV))
        for location, env in envs:
            (location / "versions").mkdir(parents=True)
            (location / "env.py").write_text(env)
            (location / "script.py.mako").write_text(_SCRIPT_TEMPLATE)

    def config(self, location: Path, url: str) -> Config:
        config = alembic_config(str(location), url)
        config.attributes[AlembicAttribute.STORE_SCHEMA] = self.application
        return config

    def write_revision(self, location: Path, name: str, source: str) -> None:
        (location / "versions" / f"{name}.py").write_text(source)

    def revision(self) -> Path:
        """The one revision of the structural tree."""
        (path,) = (self.structural / "versions").glob("*.py")
        return path


async def upgraded_trees(
    database: ScopedDatabase, product: Any, tmp_path: Path, *, schema: str | None = None
) -> Trees:
    """The trees of *product* after its autogenerated first revision is upgraded."""
    application = application_for(product, database, tmp_path, schema=schema)
    trees = Trees(tmp_path, application)
    config = trees.config(trees.structural, database.migrator)
    await asyncio.to_thread(command.revision, config, "initial", autogenerate=True)
    await asyncio.to_thread(command.upgrade, config, "head")
    return trees


@pytest.fixture(scope="module")
def rosters_upgraded(
    module_database_uri: str,
    module_created_roles: set[str],
    tmp_path_factory: pytest.TempPathFactory,
) -> tuple[ScopedDatabase, Trees]:
    """The ``rosters`` database and trees, bootstrapped and upgraded once per module."""
    bootstrap = bootstrap_factory(module_database_uri, module_created_roles)
    database = asyncio.run(bootstrap("rosters_auto"))
    tmp_path = tmp_path_factory.mktemp("rosters_auto")
    return database, asyncio.run(upgraded_trees(database, rosters, tmp_path, schema="rosters_auto"))


_LABELS = (
    ("AS privileged_owner", "review"),
    ("SELECT current_user, current_schema()", "landing"),
    ("'functions' AS kind", "revision"),
    ("pg_event_trigger", "event_triggers"),
    ("pg_advisory_unlock", "unlock"),
    ("pg_advisory_lock", "lock"),
    ("statement_timeout", "timeouts"),
    ("set_config('lock_timeout'", "lock_timeout"),
    ("pg_catalog, pg_temp", "guard_first"),
    ("pg_catalog.pg_class.relname", "table_check"),
    ("prepare_version_tables", "prepare"),
    ("assert_scoped_schema", "assert"),
)


@pytest.fixture
def loom_statements() -> Iterator[list[str]]:
    """Every statement, commit and rollback any engine runs meanwhile; unlabelled ones as other."""
    log: list[str] = []

    def executed(_conn: Connection, _cursor: Any, statement: str, *_args: Any) -> None:
        log.append(next((label for fragment, label in _LABELS if fragment in statement), "other"))

    listeners = {
        "before_cursor_execute": executed,
        "commit": lambda _conn: log.append("commit"),
        "rollback": lambda _conn: log.append("rollback"),
    }
    for name, listener in listeners.items():
        event.listen(Engine, name, listener)
    yield log
    for name, listener in listeners.items():
        event.remove(Engine, name, listener)


NoopRevision = Callable[[ScopedDatabase, StoreSchema], Awaitable[Config]]


@pytest.fixture
def noop_revision(tmp_path: Path) -> NoopRevision:
    """Write one empty structural revision for a store and return its migrator's config."""

    async def written(database: ScopedDatabase, application: StoreSchema) -> Config:
        trees = Trees(tmp_path, application)
        config = trees.config(trees.structural, database.migrator)
        await asyncio.to_thread(command.revision, config, "noop")
        return config

    return written


class PartitionInstall(Protocol):
    """Install the partitioned notes schema over the requested guard revisions."""

    async def __call__(
        self, revisions: GuardRevisions = GUARD_REVISIONS
    ) -> tuple[str, ScopedDatabase, StoreSchema]: ...


@pytest.fixture
def partition_install(scoped_database: BootstrapFactory, tmp_path: Path) -> PartitionInstall:
    """Build fresh partitioned notes schemas for a test."""

    async def install(
        revisions: GuardRevisions = GUARD_REVISIONS,
    ) -> tuple[str, ScopedDatabase, StoreSchema]:
        schema = f"np{secrets.token_hex(3)}"
        database = await scoped_database(schema, revisions=revisions)
        application = application_for(notes, database, tmp_path, schema=schema)
        await application.create_tables(database.migrator)
        return schema, database, application

    return install


@pytest.fixture
async def first_revision_install(
    partition_install: PartitionInstall,
) -> tuple[str, ScopedDatabase, StoreSchema]:
    """A schema created over a guard that holds only revision 1."""
    return await partition_install(GUARD_REVISIONS.as_of(1))


@pytest.fixture
async def foreign_parent(
    partition_install: PartitionInstall,
) -> AsyncIterator[tuple[ScopedDatabase, StoreSchema]]:
    """An installed ``notes`` whose guard registers ``stray`` under a parent outside the schema.

    The parent is named ``note_events``, as the model's partitioned table, but
    lives in another schema, so ``stray`` stands for no model table. The
    registration is removed afterwards: the guard's event triggers assert it
    on every later DDL in the database.
    """
    schema, database, application = await partition_install()
    registry = f"loom_guard_{schema}.scoped_table"
    await database.superuser_user.execute(
        f"CREATE SCHEMA {schema}_other AUTHORIZATION {schema}_owner",
        f"SET LOCAL ROLE {schema}_owner",
        f"CREATE TABLE {schema}_other.note_events (at date NOT NULL) PARTITION BY RANGE (at)",
        f"CREATE TABLE {schema}.stray PARTITION OF {schema}_other.note_events "
        "FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "RESET ROLE",
        f"INSERT INTO {registry} VALUES ('{schema}.stray'::regclass, '[]'::jsonb, '{{}}')",
    )
    yield database, application
    await database.superuser_user.execute(
        f"DELETE FROM {registry} WHERE rel = '{schema}.stray'::regclass"
    )


@pytest.fixture
async def damaged_guard(
    scoped_database: BootstrapFactory, tmp_path: Path
) -> tuple[ScopedDatabase, StoreSchema]:
    """A created ``notes`` schema whose guard has both event triggers disabled."""
    schema = f"dg{secrets.token_hex(3)}"
    database = await scoped_database(schema)
    application = application_for(notes, database, tmp_path, schema=schema)
    await application.create_tables(database.migrator)
    await database.superuser_user.execute(
        f"ALTER EVENT TRIGGER loom_guard_{schema}_ddl DISABLE",
        f"ALTER EVENT TRIGGER loom_guard_{schema}_drop DISABLE",
    )
    return database, application


SHARED_ROLES = make(DatabaseRoles, owner="notes_shared_owner", migrator="notes_shared_owner")


class HandBuilt(Protocol):
    """Build a store over the ``notes`` database whose bootstrap takes the given settings."""

    def __call__(
        self,
        *,
        roles: DatabaseRoles = ...,
        audit_retention_months: int | None = ...,
        scram_iterations: int = ...,
    ) -> tuple[ScopedDatabase, StoreSchema]: ...


@pytest.fixture
async def hand_built(scoped_database: BootstrapFactory, tmp_path: Path) -> HandBuilt:
    """A bootstrapped ``notes`` database and a hand-built store over it with bootstrap *changes*."""
    database = await scoped_database("notes_shared")
    application = application_for(notes, database, tmp_path, schema="notes_shared")
    bootstrap = application.bootstrap
    assert bootstrap is not None

    def built(**changes: Any) -> tuple[ScopedDatabase, StoreSchema]:
        return database, replace(application, bootstrap=replace(bootstrap, **changes))

    return built


StreamedResults = Callable[[], AbstractContextManager[None]]


@pytest.fixture
def streamed_results() -> StreamedResults:
    """Open a block in which every engine connection streams its results (``stream_results``).

    A block, not the whole test: async setup and cleanup cannot run streamed.
    """

    def streamed(connection: Connection) -> None:
        connection.execution_options(stream_results=True)

    @contextmanager
    def block() -> Iterator[None]:
        event.listen(Engine, "engine_connect", streamed)
        try:
            yield
        finally:
            event.remove(Engine, "engine_connect", streamed)

    return block


@dataclass(frozen=True)
class NestedObservation:
    """What the outer transaction saw around a nested execution that elevated."""

    flag_inside: str
    flag_after: str
    pid_before: int
    pid_after: int
    bodies: tuple[str, ...]


@pytest.fixture
async def nested(
    scoped_database: BootstrapFactory, tmp_path: Path, notes_policy: NotesPolicy
) -> NestedObservation:
    """Observe the outer transaction before and after a nested elevation."""
    pid = text("SELECT pg_backend_pid()")
    schema = f"notes_nested_{secrets.token_hex(3)}"
    database = await scoped_database(schema)
    application = application_for(notes, database, tmp_path, schema=schema)
    await application.create_tables(database.migrator)
    manager = open_session_manager_at(
        database.write,
        session_settings=DeferredScopedSettings.from_schema(application).provider(
            application.scoped
        ),
    )
    try:
        with IdentityContext.as_transport_caller(make(Identity, subject=U1)):
            sink = sink_for(manager, "editor", policy=notes_policy)
            insert = (
                "INSERT INTO notes (owner_id, editor, body) VALUES ('" + U1 + "', 'ana', :body)"
            )
            async with (
                ElevationFrame.open(owns_transaction=True, sink=sink),
                SQLAlchemyUnitOfWork(manager),
            ):
                session = manager.active_session
                assert session is not None
                await session.execute(text(insert), {"body": "before nested"})
                pid_before = (await session.execute(pid)).scalar_one()
                async with ElevationFrame.open(owns_transaction=False, sink=sink):
                    await make(ElevableScope, scope="editor", policy=notes_policy).elevate(
                        DECISION, at=Scope.from_segments(U1)
                    )
                    flag_inside = (await session.execute(text(FLAG))).scalar_one()
                flag_after = (await session.execute(text(FLAG))).scalar_one()
                pid_after = (await session.execute(pid)).scalar_one()
                await session.execute(text(insert), {"body": "after nested"})
    finally:
        await manager.close()
    engine = create_async_engine(database.bypass, poolclass=NullPool)
    try:
        async with engine.connect() as conn:
            query = text(f"SELECT body FROM {schema}.notes WHERE owner_id = :owner ORDER BY body")
            bodies = tuple((await conn.execute(query, {"owner": U1})).scalars())
    finally:
        await engine.dispose()
    return make(
        NestedObservation,
        flag_inside=flag_inside,
        flag_after=flag_after,
        pid_before=pid_before,
        pid_after=pid_after,
        bodies=bodies,
    )


@pytest.fixture
async def identity_app(
    scoped_database: BootstrapFactory, tmp_path: Path, notes_installed: InstalledEntryPoints
) -> AsyncIterator[Application]:
    """The composed application, running against a fresh seeded schema."""
    schema = f"notes_ident_{secrets.token_hex(3)}"
    database = await scoped_database(schema)
    application = application_for(notes, database, tmp_path, schema=schema)
    await application.create_tables(database.migrator)
    await seed_notes(database.bypass)
    document: dict[str, Any] = yaml.safe_load((tmp_path / f"{schema}.yaml").read_text())
    document["app"]["packages"].append("tests.integration.rls.apps.nested_identity")
    document["stores"]["settings"] = {"cursors": {"signing": "ephemeral"}}
    path = tmp_path / "app.yaml"
    path.write_text(yaml.safe_dump(document))
    from loom.http.fastapi.runtime import FastAPIRuntime

    running = Project.load(str(path), environment="test", installed=notes_installed).compose(
        FastAPIRuntime()
    )
    async with running.running():
        yield running


@pytest.fixture
def identity_invoker(identity_app: Application) -> AppInvoker:
    """The running application's invoker."""
    return cast(AppInvoker, identity_app.kernel.invoker)


@pytest.fixture
def ambient(request: pytest.FixtureRequest) -> Iterator[None]:
    """Install the ambient identity the way the REST middleware does; ``None`` installs none."""
    subject: str | None = request.param
    if subject is None:
        yield
        return
    with IdentityContext.as_transport_caller(make(Identity, subject=subject)):
        yield


@dataclass(frozen=True)
class ScopedElevationApplication:
    app: AppInvoker
    manager: SessionManager
    sink: object
    bodies_sql: str
    bypass_user: UserConnection

    async def outcome(self) -> tuple[str, str]:
        """Every body, read through the bypass user, and the next checkout's raw flag."""
        bodies = await self.bypass_user.scalar(self.bodies_sql)
        async with self.manager.engine.connect() as connection:
            return bodies, (await connection.execute(text(FLAG))).scalar_one()


@pytest.fixture
async def elevation_app(
    scoped_database: BootstrapFactory, tmp_path: Path, notes_installed: InstalledEntryPoints
) -> AsyncIterator[ScopedElevationApplication]:
    schema = f"notes_sink_{secrets.token_hex(3)}"
    database = await scoped_database(schema)
    application = application_for(notes, database, tmp_path, schema=schema)
    await application.create_tables(database.migrator)
    await seed_notes(database.bypass)
    document: dict[str, Any] = yaml.safe_load((tmp_path / f"{schema}.yaml").read_text())
    document["app"]["packages"].append("tests.integration.rls.apps.scoped_elevation")
    document["stores"]["default"]["pool"] = {"size": 1, "max_overflow": 0}
    document["stores"]["settings"] = {"cursors": {"signing": "ephemeral"}}
    (tmp_path / "app.yaml").write_text(yaml.safe_dump(document))
    from loom.http.fastapi.runtime import FastAPIRuntime

    built = Project.load(
        str(tmp_path / "app.yaml"), environment="test", installed=notes_installed
    ).compose(FastAPIRuntime())
    from tests.integration.rls.apps.scoped_elevation import FLAGS

    FLAGS.clear()
    with IdentityContext.as_transport_caller(make(Identity, subject=U1)):
        async with built.running():
            yield make(
                ScopedElevationApplication,
                app=cast(AppInvoker, built.kernel.invoker),
                manager=built.kernel.container.resolve(SessionManager),
                sink=built.kernel.container.resolve(ElevationSink),
                bodies_sql=f"SELECT string_agg(body, ',' ORDER BY body) FROM {schema}.notes",
                bypass_user=database.bypass_user,
            )


@pytest.fixture
async def two_store_app(
    two_stores: TwoStores, notes_installed: InstalledEntryPoints
) -> AsyncIterator[Application]:
    application = two_stores.compose(notes_installed)
    async with application.running():
        yield application


@dataclass(frozen=True, slots=True)
class ReviewedSchema:
    """An installed schema a test changes by hand and reviews."""

    database: ScopedDatabase
    application: StoreSchema

    async def break_by_hand(self, *statements: str) -> None:
        """Run *statements* as the superuser with the guard's event triggers off.

        ``{s}`` stands for the schema's name.
        """
        schema = self.database.schema
        triggers = tuple(f"loom_guard_{schema}_{event}" for event in ("ddl", "drop"))
        await self.database.superuser_user.execute(
            *(f"ALTER EVENT TRIGGER {trigger} DISABLE" for trigger in triggers),
            *(statement.format(s=schema) for statement in statements),
            *(f"ALTER EVENT TRIGGER {trigger} ENABLE ALWAYS" for trigger in triggers),
        )

    async def findings(self, *, at_head: bool = True) -> list[Finding]:
        """What :class:`SchemaReview` reports to the superuser."""
        engine = create_async_engine(self.database.superuser, poolclass=NullPool)
        try:
            async with engine.connect() as connection:
                review = await connection.run_sync(
                    SchemaReview.read, self.application, judged=None if at_head else frozenset()
                )
        finally:
            await engine.dispose()
        return review.findings()


@pytest.fixture
async def reviewed_notes(partition_install: PartitionInstall) -> ReviewedSchema:
    """A created ``notes`` schema whose partitioned table holds one month."""
    _, database, application = await partition_install()
    await PartitionRun.ensure_range_partitions(
        database.migrator, application, notes.NoteEvent, date(2026, 1, 1), date(2026, 2, 1)
    )
    return make(ReviewedSchema, database=database, application=application)


@pytest.fixture
async def reviewed_devices(scoped_database: BootstrapFactory, tmp_path: Path) -> ReviewedSchema:
    """A created ``devices`` schema, whose ``gateways`` hold two scopes that apply to reads."""
    database = await scoped_database(devices.SCHEMA)
    application = application_for(devices, database, tmp_path)
    await application.create_tables(database.migrator)
    return make(ReviewedSchema, database=database, application=application)


@pytest.fixture
def outsider_roles(reviewed_notes: ReviewedSchema, created_roles: set[str]) -> None:
    """Drop, with the database, the roles a membership case creates by hand."""
    schema = reviewed_notes.database.schema
    created_roles.update(f"{schema}_{suffix}" for suffix in ("mid", "extra", "admin"))


_REVISION = """revision = {revision!r}
down_revision = {down!r}


def upgrade() -> None:
    from alembic import op

{upgrade}


def downgrade() -> None:
    from alembic import op

{downgrade}
"""


@dataclass(frozen=True, slots=True)
class MigratedSchema:
    """``notes`` upgraded to head through Alembic, taking further revisions."""

    reviewed: ReviewedSchema
    trees: Trees

    @property
    def config(self) -> Config:
        return self.trees.config(self.trees.structural, self.reviewed.database.migrator)

    def add_revision(self, revision: str, *statements: str, outside: tuple[str, ...] = ()) -> None:
        """A revision after the head that runs *statements*, then *outside* in autocommit."""
        lines = [f"op.execute({statement!r})" for statement in statements]
        if outside:
            lines.append("with op.get_context().autocommit_block():")
            lines += [f"    op.execute({statement!r})" for statement in outside]
        self.add_scripted_revision(revision, "\n".join(lines) or "pass")

    def add_scripted_revision(self, revision: str, upgrade: str, downgrade: str = "pass") -> None:
        """A revision after the head with these bodies; ``{s}`` stands for the schema."""
        schema = self.reviewed.database.schema
        source = _REVISION.format(
            revision=revision,
            down=ScriptDirectory(str(self.trees.structural)).get_current_head(),
            upgrade=indent(upgrade.replace("{s}", schema), "    "),
            downgrade=indent(downgrade.replace("{s}", schema), "    "),
        )
        self.trees.write_revision(self.trees.structural, revision, source)

    async def applied(self) -> str:
        """The structure revision the database records."""
        schema = self.reviewed.database.schema
        return await self.reviewed.database.superuser_user.scalar(
            f"SELECT version_num FROM {schema}.alembic_version"
        )


@pytest.fixture
async def migrated_notes(scoped_database: BootstrapFactory, tmp_path: Path) -> MigratedSchema:
    schema = f"mn{secrets.token_hex(3)}"
    database = await scoped_database(schema)
    trees = await upgraded_trees(database, notes, tmp_path, schema=schema)
    reviewed = make(ReviewedSchema, database=database, application=trees.application)
    return make(MigratedSchema, reviewed=reviewed, trees=trees)
