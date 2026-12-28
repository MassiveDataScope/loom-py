"""A database provisioned with plain SQL, as an administrator would, and no bootstrap."""

from __future__ import annotations

import ast
import asyncio
import copy
import datetime as dt
import re
import secrets
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, Protocol, cast

import pytest
import yaml
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool
from typer.testing import CliRunner, Result

from loom.cli.app import app
from loom.core.config import ConfigContext
from loom.core.identity import Identity, IdentityContext
from loom.core.stores.catalog import DEFAULT_STORE
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations import UpgradeReport
from loom.stores.sqlalchemy.rls import PartitionRun
from loom.testing import make
from tests.integration.rls.apps import (
    accounting,
    accounting_drafts,
    crawl_engine,
    crawl_engine_scoped,
    crawl_engine_shared,
    crawl_pins,
    crawl_shop,
    linked_drafts,
    payments,
    payments_by_department,
    sealed_payouts,
    shelving,
    tickets_company,
    tickets_open,
    tickets_plain,
    tickets_team,
)
from tests.integration.rls.conftest import (
    BACKEND_PID,
    MigratedSchema,
    ReviewedSchema,
    ScopedDatabase,
    Trees,
    UserConnection,
)
from tests.integration.rls.test_two_stores import Store

APP = accounting.__name__
DRAFTS = accounting_drafts.__name__
LINKED_DRAFTS = linked_drafts.__name__
SEALED_PAYOUTS = sealed_payouts.__name__
PAYMENTS = payments.__name__
PAYMENTS_BY_DEPARTMENT = payments_by_department.__name__
TICKETS_OPEN = tickets_open.__name__
TICKETS_PLAIN = tickets_plain.__name__
TICKETS_TEAM = tickets_team.__name__
TICKETS_COMPANY = tickets_company.__name__
SHELVING = shelving.__name__
ENGINE = crawl_engine.__name__
SHOP = crawl_shop.__name__
SHARED_ENGINE = crawl_engine_shared.__name__
SCOPED_ENGINE = crawl_engine_scoped.__name__
PINS = crawl_pins.__name__
_GROUP_ENV = """from loom.stores.sqlalchemy.migrations import RevisionKind, RevisionLine

RevisionLine.run_alembic_env(kind=RevisionKind.STRUCTURE, group="{group}")
"""
LIBRARY_USERS = {"nightly": "read_all", "setup": "write_all"}
PAYMENT_SEED = (
    "INSERT INTO {s}.payments (company, paid_on, id, department) VALUES "
    "('acme', '2026-01-10', 1, 'sales'), ('acme', '2026-02-10', 2, 'support'), "
    "('globex', '2026-01-10', 3, 'sales')"
)
JANUARY = dt.date(2026, 1, 1)
MARCH = dt.date(2026, 3, 1)
_COMPANIES = text("SELECT company || ':' || id FROM invoices ORDER BY 1")
SEED = (
    "INSERT INTO {s}.invoices (company, subsidiary, department, id, status, total, iban) VALUES "
    "('acme', 'north', 'sales', 101, 'open', 10, 'ES1'), "
    "('acme', 'north', 'support', 102, 'open', 20, 'ES2'), "
    "('acme', 'south', 'sales', 103, 'open', 30, 'ES3'), "
    "('globex', 'north', 'sales', 201, 'open', 40, 'ES4')"
)


class Provision(Protocol):
    """Create the roles and the empty schema of one application, as an administrator would."""

    async def __call__(self) -> ScopedDatabase: ...


@pytest.fixture
def provision(database_uri: str, created_roles: set[str]) -> Provision:
    async def provisioned() -> ScopedDatabase:
        s = f"acc{secrets.token_hex(3)}"
        owner, migrator, readers, writers = (
            f"{s}_{role}" for role in ("owner", "migrator", "readers", "writers")
        )
        reader, writer = f"{s}_ro", f"{s}_rw"
        nightly, setup = f"{s}_nightly", f"{s}_setup"
        password = secrets.token_hex(12)
        created_roles.update({owner, migrator, readers, writers, reader, writer, nightly, setup})
        await make(UserConnection, url=database_uri).execute(
            *(f"CREATE ROLE {role} NOLOGIN" for role in (owner, readers, writers)),
            f"CREATE ROLE {migrator} LOGIN NOINHERIT PASSWORD '{password}'",
            *(f"CREATE ROLE {user} LOGIN PASSWORD '{password}'" for user in (reader, writer)),
            f"GRANT {owner} TO {migrator}",
            f"GRANT {readers} TO {reader}",
            f"GRANT {readers}, {writers} TO {writer}",
            f"CREATE SCHEMA {s} AUTHORIZATION {owner}",
            *(
                f"CREATE ROLE {user} LOGIN BYPASSRLS PASSWORD '{password}'"
                for user in (nightly, setup)
            ),
            f"GRANT USAGE ON SCHEMA {s} TO {readers}, {writers}, {nightly}, {setup}",
            f"ALTER ROLE {migrator} SET role = {owner}",
            *(
                f"ALTER ROLE {user} SET search_path = {s}"
                for user in (migrator, reader, writer, nightly, setup)
            ),
        )
        base = ScopedDatabase(
            schema=s, superuser=database_uri, migrator="", read="", write="", bypass=""
        )
        return ScopedDatabase(
            schema=s,
            superuser=database_uri,
            migrator=base.as_user(migrator, password),
            read=base.as_user(reader, password),
            write=base.as_user(writer, password),
            bypass="",
            read_all=base.as_user(nightly, password),
            write_all=base.as_user(setup, password),
        )

    return provisioned


class AccountingConfig(Protocol):
    """Write the configuration of an accounting application over ``database``."""

    def __call__(
        self,
        database: ScopedDatabase,
        *packages: str,
        pool_size: int = ...,
        users: Mapping[str, str] | None = ...,
    ) -> Path: ...


@pytest.fixture
def accounting_config(tmp_path: Path) -> AccountingConfig:
    def written(
        database: ScopedDatabase,
        *packages: str,
        pool_size: int = 2,
        users: Mapping[str, str] | None = None,
    ) -> Path:
        s = database.schema
        declared = {"ro": "read", "rw": "write", **(users or {})}
        document = {
            "app": {"name": s, "packages": list(packages or (APP,))},
            "stores": {
                "default": {
                    "backend": "sqlalchemy",
                    "url": database.write,
                    "pool": {"size": pool_size, "max_overflow": 0},
                    "schema": {
                        "mode": "external",
                        "name": s,
                        "roles": {"owner": f"{s}_owner", "migrator": f"{s}_migrator"},
                        "database_users": {
                            f"{s}_{user}": {"login": True, "access": access}
                            for user, access in declared.items()
                        },
                        "scopes": dict(accounting.SCOPE_BINDINGS),
                        "groups": {"readers": f"{s}_readers", "writers": f"{s}_writers"},
                        "version_tables": {
                            "structure": "alembic_version",
                            "data": "alembic_version_data",
                        },
                    },
                },
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
        }
        path = tmp_path / f"{s}.yaml"
        path.write_text(yaml.safe_dump(document))
        return path

    return written


class Migrate(Protocol):
    """Autogenerate and upgrade the first revision of ``packages``, then seed the invoices."""

    async def __call__(
        self, *packages: str, users: Mapping[str, str] | None = None
    ) -> MigratedSchema: ...


@pytest.fixture
def migrate(provision: Provision, accounting_config: AccountingConfig, tmp_path: Path) -> Migrate:
    async def migrated(*packages: str, users: Mapping[str, str] | None = None) -> MigratedSchema:
        database = await provision()
        configured = accounting_config if users is None else partial(accounting_config, users=users)
        path = configured(database, *packages)
        application = StoreSchema.from_config(str(path))
        trees = Trees(tmp_path, application)
        config = trees.config(trees.structural, database.migrator)
        await asyncio.to_thread(command.revision, config, "initial", autogenerate=True)
        await asyncio.to_thread(command.upgrade, config, "head")
        if not packages or APP in packages:
            await database.superuser_user.execute(SEED.format(s=database.schema))
        reviewed = make(ReviewedSchema, database=database, application=application)
        return make(MigratedSchema, reviewed=reviewed, trees=trees)

    return migrated


@pytest.fixture
async def books(migrate: Migrate) -> MigratedSchema:
    """The accounting schema migrated to head and seeded."""
    return await migrate()


@pytest.fixture
async def library(migrate: Migrate) -> MigratedSchema:
    """The store without row-level security, with its all-rows users, migrated to head."""
    return await migrate(SHELVING, users=LIBRARY_USERS)


class ConfigOf(Protocol):
    """The Alembic config of a migrated schema as the application reads it with other models."""

    def __call__(self, books: MigratedSchema, *packages: str) -> Config: ...


@pytest.fixture
def config_of(accounting_config: AccountingConfig) -> ConfigOf:
    def configured(books: MigratedSchema, *packages: str) -> Config:
        database = books.reviewed.database
        config = books.trees.config(books.trees.structural, database.migrator)
        application = StoreSchema.from_config(str(accounting_config(database, *packages)))
        config.attributes["loom.store_schema"] = application
        return config

    return configured


@dataclass(frozen=True)
class Generated:
    """The revision autogenerate wrote over a migrated schema for other models."""

    books: MigratedSchema
    config: Config

    @property
    def path(self) -> Path:
        """The file of the head revision."""
        scripts = ScriptDirectory(str(self.books.trees.structural))
        return Path(scripts.get_revision("head").path)

    def operations(self, function: str) -> list[str]:
        """What each statement of ``upgrade`` or ``downgrade`` calls, or ``raise`` or ``pass``."""
        module = ast.parse(self.path.read_text())
        (found,) = (
            node
            for node in module.body
            if isinstance(node, ast.FunctionDef) and node.name == function
        )
        statements = (ast.unparse(statement) for statement in found.body)
        return [re.split(r"[ (]", call.removeprefix("op."))[0] for call in statements]

    def edit(self, generated: str, written: str) -> None:
        """Replace the ``generated`` line with what a developer writes."""
        source = self.path.read_text()
        assert generated in source
        self.path.write_text(source.replace(generated, written))

    async def upgrade(self) -> None:
        await asyncio.to_thread(command.upgrade, self.config, "head")

    async def check(self) -> None:
        await asyncio.to_thread(self.config.attributes["loom.store_schema"].check, self.config)

    async def generate_next(self) -> Generated:
        """Autogenerate one more revision for the same models."""
        await asyncio.to_thread(command.revision, self.config, "next", autogenerate=True)
        return self


class Autogenerate(Protocol):
    """Autogenerate the revision that takes ``books`` to the models of ``packages``."""

    async def __call__(self, books: MigratedSchema, *packages: str) -> Generated: ...


@pytest.fixture
def autogenerate(config_of: ConfigOf) -> Autogenerate:
    async def generated(books: MigratedSchema, *packages: str) -> Generated:
        return await Generated(books, config_of(books, *packages)).generate_next()

    return generated


AsAgent = Callable[[str, Mapping[str, str]], Awaitable[set[Any]]]
"""Run one statement as the write user under ``loom.scope.*`` settings; its first column."""

AgentOf = Callable[[MigratedSchema], AsAgent]


@pytest.fixture
def agent_of() -> AgentOf:
    def of(books: MigratedSchema) -> AsAgent:
        async def run(statement: str, scopes: Mapping[str, str]) -> set[Any]:
            engine = create_async_engine(books.reviewed.database.write, poolclass=NullPool)
            try:
                async with engine.begin() as connection:
                    for name, value in scopes.items():
                        await connection.execute(
                            text("SELECT set_config(:name, :value, true)"),
                            {"name": f"loom.scope.{name}", "value": value},
                        )
                    return set((await connection.execute(text(statement))).scalars())
            finally:
                await engine.dispose()

        return run

    return of


@pytest.fixture
def as_agent(books: MigratedSchema, agent_of: AgentOf) -> AsAgent:
    return agent_of(books)


@dataclass(frozen=True)
class Api:
    """One API process: the store's wiring serving every company through its one pool."""

    store: Store

    @property
    def invoices(self) -> Any:
        return self.store.notes

    async def creates_invoice(self, company: str) -> None:
        """A unit of work that creates one north sales invoice of ``company``."""
        invoice = accounting.Invoice(
            company=company,
            subsidiary="north",
            department="sales",
            status="open",
            total=1,
            iban="ES9",
        )
        async with self.store.unit_of_work():
            await self.invoices.create(invoice)

    async def completes(self) -> None:
        """A unit of work that reads and commits."""
        async with self.store.unit_of_work():
            await self.store.session.execute(_COMPANIES)

    async def fails(self) -> None:
        """A unit of work whose statement fails."""
        failing = self._divide_by_zero()
        with pytest.raises(DBAPIError, match="division by zero"):
            await failing

    async def _divide_by_zero(self) -> None:
        async with self.store.unit_of_work():
            await self.store.session.execute(text("SELECT 1 / 0"))

    async def gets_cancelled(self) -> None:
        """A unit of work cancelled after it read."""
        hanging = asyncio.wait_for(self._read_then_wait(), 0.05)
        with pytest.raises(TimeoutError):
            await hanging

    async def _read_then_wait(self) -> None:
        async with self.store.unit_of_work():
            await self.store.session.execute(_COMPANIES)
            await asyncio.sleep(10)

    async def observed(self) -> tuple[int, list[str]]:
        """The backend that served a unit of work, and the invoices it showed."""
        async with self.store.unit_of_work():
            session = self.store.session
            pid = (await session.execute(BACKEND_PID)).scalar_one()
            return pid, list((await session.execute(_COMPANIES)).scalars())

    async def request(self, company: str | None, call: Callable[[], Awaitable[Any]]) -> Any:
        """Run ``call`` as the north sales agent of ``company``; anonymous without one."""
        if company is None:
            return await call()
        attributes = {"company": company, "subsidiary": "north", "department": "sales"}
        identity = make(Identity, subject=f"agent@{company}", attributes=attributes)
        with IdentityContext.as_transport_caller(identity):
            return await call()


class Serve(Protocol):
    """Start the API over the seeded schema with a pool of ``pool_size`` connections."""

    async def __call__(self, pool_size: int = ...) -> Api: ...


@pytest.fixture
async def serve(books: MigratedSchema, accounting_config: AccountingConfig) -> AsyncIterator[Serve]:
    started: list[tuple[Store, Any]] = []

    async def served(pool_size: int = 2) -> Api:
        path = accounting_config(books.reviewed.database, pool_size=pool_size)
        ctx = ConfigContext.from_dict(yaml.safe_load(path.read_text()))
        store = Store.from_config(ctx, DEFAULT_STORE, accounting.Invoice, accounting.TaxRate)
        await store.wiring.startup_checks()
        lifespan = store.wiring.lifespan_init()
        await lifespan.__aenter__()
        started.append((store, lifespan))
        return Api(store)

    yield served
    for store, lifespan in started:
        await lifespan.__aexit__(None, None, None)
        await store.manager.close()


class SeedMonths(Protocol):
    """Create January's and February's partitions of the payments and seed them."""

    async def __call__(self, database: ScopedDatabase, application: StoreSchema) -> None: ...


@pytest.fixture
def seed_months() -> SeedMonths:
    async def seeded(database: ScopedDatabase, application: StoreSchema) -> None:
        await PartitionRun.ensure_range_partitions(
            database.migrator, application, payments.Payment, JANUARY, MARCH
        )
        await database.superuser_user.execute(PAYMENT_SEED.format(s=database.schema))

    return seeded


@pytest.fixture
async def ledger(migrate: Migrate, seed_months: SeedMonths) -> MigratedSchema:
    """The accounting schema with payments, migrated to head, two months seeded."""
    books = await migrate(APP, PAYMENTS)
    await seed_months(books.reviewed.database, books.reviewed.application)
    return books


@pytest.fixture
def as_clerk(ledger: MigratedSchema, agent_of: AgentOf) -> AsAgent:
    return agent_of(ledger)


@pytest.fixture
async def created_ledger(
    provision: Provision, accounting_config: AccountingConfig, seed_months: SeedMonths
) -> ReviewedSchema:
    """Payments created by ``create_tables`` for a ``read_all`` user, two months seeded."""
    database = await provision()
    path = accounting_config(database, APP, PAYMENTS, users={"nightly": "read_all"})
    application = StoreSchema.from_config(str(path))
    await application.create_tables(database.migrator)
    await seed_months(database, application)
    return make(ReviewedSchema, database=database, application=application)


@pytest.fixture
async def granted_by_hand(ledger: MigratedSchema) -> None:
    """The writers hold ``SELECT`` and ``INSERT`` on January's partition, granted by hand."""
    database = ledger.reviewed.database
    await database.superuser_user.execute(
        f"GRANT SELECT, INSERT ON {database.schema}.payments_p202601 TO {database.schema}_writers"
    )


@pytest.fixture
async def migrator_connection(ledger: MigratedSchema) -> AsyncIterator[AsyncConnection]:
    """An open connection of the migrator, with no transaction begun."""
    engine = create_async_engine(ledger.reviewed.database.migrator, poolclass=NullPool)
    async with engine.connect() as connection:
        yield connection
    await engine.dispose()


@dataclass(frozen=True)
class GroupedStore:
    """A store whose groups of tables are migrated by one Alembic tree each.

    ``config_path`` is the application's configuration.
    """

    groups: Mapping[str, MigratedSchema]
    config_path: Path

    @property
    def database(self) -> ScopedDatabase:
        return next(iter(self.groups.values())).reviewed.database

    @property
    def application(self) -> StoreSchema:
        return next(iter(self.groups.values())).reviewed.application

    def reading(self, *packages: str, **models: str) -> GroupedStore:
        """The same database and trees, for an application that scans ``packages``.

        ``models`` is the package each group it names holds from now on.
        """
        document = yaml.safe_load(self.config_path.read_text())
        document["app"]["packages"] = list(packages)
        for entry in document["stores"]["default"]["schema"]["migrations"]:
            name = entry["name"]
            entry["models"] = [models[name]] if name in models else entry["models"]
        path = self.config_path.with_name("reading.yaml")
        path.write_text(yaml.safe_dump(document))
        application = StoreSchema.from_config(str(path))
        reviewed = make(ReviewedSchema, database=self.database, application=application)
        groups: dict[str, MigratedSchema] = {}
        for group, migrated in self.groups.items():
            trees = copy.copy(migrated.trees)
            trees.application = application
            groups[group] = make(MigratedSchema, reviewed=reviewed, trees=trees)
        return GroupedStore(groups, path)

    def with_tree_moved(self, group: str, folder: str) -> StoreSchema:
        """The application once the tree of ``group`` is a sibling ``folder``."""
        tree = self.groups[group].trees.structural
        moved = tree.rename(tree.with_name(folder))
        document = yaml.safe_load(self.config_path.read_text())
        (entry,) = (
            entry
            for entry in document["stores"]["default"]["schema"]["migrations"]
            if entry["name"] == group
        )
        entry["script_location"] = str(moved)
        path = self.config_path.with_name("moved.yaml")
        path.write_text(yaml.safe_dump(document))
        return StoreSchema.from_config(str(path))

    def generated(self, group: str) -> Generated:
        return Generated(self.groups[group], self.groups[group].config)

    async def migrates(self, group: str) -> Generated:
        """Autogenerate the next revision of ``group`` and upgrade it."""
        generated = await self.generated(group).generate_next()
        await generated.upgrade()
        return generated

    async def upgrades(self, group: str, revision: str = "head") -> None:
        await asyncio.to_thread(command.upgrade, self.groups[group].config, revision)

    async def releases(self) -> UpgradeReport:
        """Upgrade every group in one call, as the migrator."""
        return await self.application.upgrade(self.database.migrator)

    async def history(self, group: str) -> tuple[str, ...]:
        """The revisions the version table of ``group`` records."""
        return await self.database.superuser_user.scalars(
            f"SELECT version_num FROM {self.database.schema}.alembic_version_{group}"
        )

    async def break_by_hand(self, *statements: str) -> None:
        """Run *statements* as the superuser; ``{s}`` stands for the schema."""
        await self.database.superuser_user.execute(
            *(statement.format(s=self.database.schema) for statement in statements)
        )


class DeclareGroups(Protocol):
    """An empty schema whose groups hold the given packages, in the order given."""

    async def __call__(self, **groups: str) -> GroupedStore: ...


@pytest.fixture
def declare_groups(
    provision: Provision,
    accounting_config: AccountingConfig,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> DeclareGroups:
    """Each group's tree; the first one inside an importable package."""

    async def declared(**groups: str) -> GroupedStore:
        database = await provision()
        first = next(iter(groups))
        package = f"{first}_{database.schema}"
        roots = {name: tmp_path / (package if name == first else name) for name in groups}
        locations = {name: str(root / "alembic") for name, root in roots.items()}
        locations[first] = f"{package}:alembic"
        path = accounting_config(database, *groups.values(), users=LIBRARY_USERS)
        document = yaml.safe_load(path.read_text())
        schema = document["stores"]["default"]["schema"]
        schema["version_tables"] = {"data": "alembic_version_data"}
        schema["migrations"] = [
            {
                "name": name,
                "script_location": locations[name],
                "version_table": f"alembic_version_{name}",
                "models": [models],
            }
            for name, models in groups.items()
        ]
        path.write_text(yaml.safe_dump(document))
        trees: dict[str, Trees] = {}
        for name, root in roots.items():
            trees[name] = Trees(root, cast(StoreSchema, None))
            (trees[name].structural / "env.py").write_text(_GROUP_ENV.format(group=name))
        (roots[first] / "__init__.py").write_text("")
        monkeypatch.syspath_prepend(str(tmp_path))
        application = StoreSchema.from_config(str(path))
        reviewed = make(ReviewedSchema, database=database, application=application)
        for tree in trees.values():
            tree.application = application
        return GroupedStore(
            {name: make(MigratedSchema, reviewed=reviewed, trees=trees[name]) for name in groups},
            path,
        )

    return declared


@pytest.fixture
async def grouped(declare_groups: DeclareGroups) -> GroupedStore:
    """The empty schema of an engine and a shop."""
    return await declare_groups(engine=ENGINE, shop=SHOP)


@pytest.fixture
async def migrated_groups(grouped: GroupedStore) -> GroupedStore:
    """Both groups upgraded to their first revision, the engine first."""
    for group in ("engine", "shop"):
        await grouped.migrates(group)
    return grouped


@pytest.fixture
async def released_groups(grouped: GroupedStore) -> GroupedStore:
    """Both groups with their revisions generated and none applied; heads ``e2`` and ``s2``."""
    for group, head in (("engine", "e2"), ("shop", "s2")):
        await grouped.generated(group).generate_next()
        grouped.groups[group].add_revision(head)
    return grouped


class UpgradeCommand(Protocol):
    """Run ``loom schema upgrade`` over the grouped store as its migrator."""

    async def __call__(self, report_format: str) -> Result: ...


@pytest.fixture
def upgrade_command(
    released_groups: GroupedStore, monkeypatch: pytest.MonkeyPatch
) -> UpgradeCommand:
    monkeypatch.setenv("LOOM_MIGRATOR_URL", released_groups.database.migrator)
    arguments = ["schema", "upgrade", "--config", str(released_groups.config_path), "--format"]

    async def run(report_format: str) -> Result:
        return await asyncio.to_thread(CliRunner().invoke, app, [*arguments, report_format])

    return run
