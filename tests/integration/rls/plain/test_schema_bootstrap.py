"""``loom schema bootstrap`` on a store without a guard: the roles and the empty schema."""

from __future__ import annotations

import asyncio
import re
import secrets
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pytest
import yaml
from alembic import command
from sqlalchemy import Engine, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from typer.testing import CliRunner

from loom.cli.app import app
from loom.core.model.redaction import Dsn
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.rls import SchemaBootstrap
from loom.stores.sqlalchemy.rls.administration import ISOLATED_PATH, QUIET_LOGS
from loom.testing import make
from tests.integration.rls.conftest import MigratedSchema, ScopedDatabase, Trees, UserConnection
from tests.integration.rls.plain.conftest import SHELVING, AccountingConfig, Provision, Serve

pytestmark = pytest.mark.integration

_SUFFIXES = ("owner", "migrator", "readers", "writers", "ro", "rw", "new", "nightly")
_MEMBERSHIPS = (
    "SELECT DISTINCT m.rolname || ' in ' || r.rolname FROM pg_auth_members am "
    "JOIN pg_roles r ON r.oid = am.roleid JOIN pg_roles m ON m.oid = am.member "
    "WHERE starts_with(m.rolname, :schema) ORDER BY 1"
)
_STATE = (
    "SELECT concat_ws(' ', rolname, rolcanlogin, rolbypassrls, rolinherit, rolsuper, rolconfig) "
    "FROM pg_roles WHERE starts_with(rolname, :schema) "
    "UNION ALL SELECT concat_ws(' ', nspname, pg_get_userbyid(nspowner), nspacl) "
    "FROM pg_namespace WHERE nspname = :schema "
    f"UNION ALL ({_MEMBERSHIPS}) ORDER BY 1"
)
_OWN_GRANTS = (
    "SELECT r.rolname::text FROM pg_auth_members am JOIN pg_roles r ON r.oid = am.roleid "
    "JOIN pg_roles m ON m.oid = am.member "
    "WHERE m.rolname = :admin AND (am.grantor = m.oid OR NOT am.admin_option)"
)
_CAN_ACT_AS = (
    "SELECT CASE WHEN current_setting('server_version_num')::int >= 160000 "
    "THEN pg_has_role(:admin, :role, 'SET') ELSE pg_has_role(:admin, :role, 'MEMBER') END"
)


_WITHOUT_PASSWORD = (
    "SELECT rolname::text FROM pg_authid WHERE starts_with(rolname, :schema) "
    "AND rolcanlogin AND rolpassword IS NULL ORDER BY 1"
)
_SERVER_VERSION = "SELECT current_setting('server_version_num')::int"


def _without_password(url: str) -> str:
    return make_url(url)._replace(password=None).render_as_string(hide_password=False)


@dataclass(frozen=True)
class Product:
    """One application declared over an empty database, which the command bootstraps."""

    database: ScopedDatabase
    password: str
    write_config: AccountingConfig
    is_iam: bool = False
    packages: tuple[str, ...] = ()

    async def run(self, command: str, users: Mapping[str, str] | None = None) -> tuple[int, str]:
        """Run ``loom schema <command>`` on its own thread: it calls ``asyncio.run``."""
        path = self.write_config(self.database, *self.packages, users=users)
        if self.is_iam:
            document = yaml.safe_load(path.read_text())
            store = document["stores"]["default"]
            store.update(url=_without_password(store["url"]), rds_iam={})
            path.write_text(yaml.safe_dump(document))
        result = await asyncio.to_thread(
            CliRunner().invoke, app, ["schema", command, "--config", str(path)]
        )
        if result.exception is not None and not isinstance(result.exception, SystemExit):
            raise result.exception
        return result.exit_code, result.output

    async def state(self) -> tuple[Any, ...]:
        """The schema's roles, memberships, owner and grants."""
        return await self.database.superuser_user.scalars(_STATE, schema=self.database.schema)

    def login(self, suffix: str) -> UserConnection:
        url = self.database.as_user(f"{self.database.schema}_{suffix}", self.password)
        return make(UserConnection, url=url)


@pytest.fixture
def product(
    database_uri: str,
    created_roles: set[str],
    accounting_config: AccountingConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> Product:
    s = f"acc{secrets.token_hex(3)}"
    password = secrets.token_hex(12)
    created_roles.update(f"{s}_{suffix}" for suffix in (*_SUFFIXES, "warden", "plain", "zadmin"))
    monkeypatch.setenv("LOOM_SUPERUSER_URL", database_uri)
    for suffix in _SUFFIXES:
        monkeypatch.setenv(f"LOOM_DB_PASSWORD_{s}_{suffix}".upper(), password)
    base = ScopedDatabase(s, database_uri, "", "", "", "")
    database = replace(
        base,
        migrator=base.as_user(f"{s}_migrator", password),
        read=base.as_user(f"{s}_ro", password),
        write=base.as_user(f"{s}_rw", password),
    )
    return Product(database, password, accounting_config)


@pytest.fixture
def provision(product: Product) -> Provision:
    """The command in place of the administrator's SQL."""

    async def provisioned() -> ScopedDatabase:
        code, output = await product.run("bootstrap")
        assert (code, output) == (0, "the schema is bootstrapped\n")
        return product.database

    return provisioned


@pytest.fixture
async def server(pg_admin_uri: str) -> AsyncIterator[UserConnection]:
    """The server, held by one test at a time: ``rds_iam`` is a cluster-wide role."""
    engine = create_async_engine(pg_admin_uri, poolclass=NullPool, isolation_level="AUTOCOMMIT")
    async with engine.connect() as holder:
        await holder.execute(text("SELECT pg_advisory_lock(hashtext('loom.tests.rds_iam'))"))
        if (await holder.execute(text("SELECT to_regrole('rds_iam') IS NOT NULL"))).scalar():
            pytest.skip("the server already has a role rds_iam")
        try:
            yield make(UserConnection, url=pg_admin_uri)
        finally:
            await holder.execute(text("DROP ROLE IF EXISTS rds_iam"))
    await engine.dispose()


@pytest.fixture
def token_signer(database_uri: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """The server's password stands for the signed token, without TLS."""
    token = make_url(database_uri).password
    monkeypatch.setattr(
        StoreEngine,
        "_rds_iam_arguments",
        lambda engine, url: (
            {} if engine.database.rds_iam is None else {"password": token, "ssl": False}
        ),
    )


@pytest.fixture
def token_login(
    product: Product, token_signer: None, database_uri: str, monkeypatch: pytest.MonkeyPatch
) -> Product:
    """The product declaring ``rds_iam``."""
    monkeypatch.setenv("LOOM_SUPERUSER_URL", _without_password(database_uri))
    for suffix in _SUFFIXES:
        monkeypatch.delenv(f"LOOM_DB_PASSWORD_{product.database.schema}_{suffix}".upper())
    return replace(product, is_iam=True)


@pytest.fixture
async def administrator(
    server: UserConnection,
    token_login: Product,
    database_uri: str,
    monkeypatch: pytest.MonkeyPatch,
) -> str:
    """An ``rds_iam`` administrator that is not a superuser, as the command's login."""
    admin = f"{token_login.database.schema}_zadmin"
    url = make_url(database_uri)
    await make(UserConnection, url=database_uri).execute(
        "CREATE ROLE rds_iam",
        f"CREATE ROLE {admin} LOGIN CREATEROLE PASSWORD '{url.password}'",
        f'GRANT CREATE ON DATABASE "{url.database}" TO {admin}',
        f"GRANT rds_iam TO {admin} WITH ADMIN OPTION",
    )
    superuser = make(UserConnection, url=database_uri)
    if await superuser.scalar(_SERVER_VERSION) >= 160000:
        await superuser.execute(f"ALTER ROLE {admin} SET createrole_self_grant = 'set, inherit'")
    login = url.set(username=admin).render_as_string(hide_password=False)
    monkeypatch.setenv("LOOM_SUPERUSER_URL", _without_password(login))
    return admin


class TestSchemaBootstrap:
    async def test_the_command_prepares_an_empty_database_for_upgrade_head(
        self, product: Product, books: MigratedSchema, serve: Serve
    ) -> None:
        assert await product.run("verify") == (0, "")
        api = await serve()

        await api.request("acme", lambda: api.creates_invoice("acme"))
        refused = api.request("acme", lambda: api.creates_invoice("globex"))
        with pytest.raises(DBAPIError, match="row-level security"):
            await refused

        _, seen = await api.request("acme", api.observed)
        assert {row.partition(":")[0] for row in seen} == {"acme"}
        assert len(seen) == 2

    async def test_a_store_without_row_security_goes_from_empty_to_verified(
        self, product: Product, tmp_path: Path
    ) -> None:
        library = replace(product, packages=(SHELVING,))
        assert (await library.run("bootstrap"))[0] == 0
        path = library.write_config(library.database, SHELVING)
        trees = Trees(tmp_path, StoreSchema.from_config(str(path)))
        config = trees.config(trees.structural, library.database.migrator)

        await asyncio.to_thread(command.revision, config, "initial", autogenerate=True)
        await asyncio.to_thread(command.upgrade, config, "head")
        await asyncio.to_thread(trees.application.check, config)

        assert await library.run("verify") == (0, "")

    async def test_a_second_run_converges_and_follows_the_declared_users(
        self, product: Product
    ) -> None:
        s = product.database.schema
        assert (await product.run("bootstrap"))[0] == 0
        first = await product.state()
        assert (await product.run("bootstrap"))[0] == 0
        assert await product.state() == first
        await product.database.superuser_user.execute(
            f"CREATE ROLE {s}_warden",
            f"GRANT {s}_writers TO {s}_warden WITH ADMIN OPTION",
            f"REVOKE {s}_writers FROM {s}_rw",
            f"GRANT {s}_writers TO {s}_rw GRANTED BY {s}_warden",
        )
        kept = (f"{s}_warden in {s}_writers",)
        if await product.database.superuser_user.scalar(_SERVER_VERSION) < 160000:
            await product.database.superuser_user.execute(f"DROP ROLE {s}_warden")
            kept = ()

        users = {"ro": "read", "rw": "read", "new": "write", "nightly": "read_all"}
        assert (await product.run("bootstrap", users))[0] == 0

        memberships = await product.database.superuser_user.scalars(_MEMBERSHIPS, schema=s)
        assert memberships == (
            f"{s}_migrator in {s}_owner",
            f"{s}_new in {s}_readers",
            f"{s}_new in {s}_writers",
            f"{s}_ro in {s}_readers",
            f"{s}_rw in {s}_readers",
            *kept,
        )
        assert await product.login("new").scalar("SELECT current_schema()") == s
        assert await product.login("nightly").scalar(
            "SELECT rolbypassrls AND has_schema_privilege(:schema, 'USAGE') "
            "FROM pg_roles WHERE rolname = current_user",
            schema=s,
        )

    @pytest.mark.parametrize(
        ("prepared", "users", "caller", "refusal"),
        [
            (
                "CREATE ROLE {s}_ro LOGIN BYPASSRLS CREATEROLE",
                None,
                None,
                "role {s}_ro exists with BYPASSRLS, CREATEROLE$",
            ),
            (
                "CREATE ROLE {s}_rw LOGIN",
                {"rw": "write_all"},
                None,
                "role {s}_rw exists with NOBYPASSRLS$",
            ),
            ("CREATE SCHEMA {s}", None, None, "schema {s} is owned by .+, not {s}_owner$"),
            (
                "CREATE ROLE {s}_plain LOGIN PASSWORD '{password}'",
                None,
                "plain",
                "permission denied.+ADMIN OPTION on rds_iam",
            ),
            (
                "CREATE ROLE {s}_plain LOGIN CREATEROLE PASSWORD '{password}'",
                None,
                "plain",
                'permission denied to set parameter "log_statement"',
            ),
            ("SELECT 1", {"rw": "bypass"}, None, 'access: "bypass".+need a guard'),
        ],
        ids=["attributes", "access-change", "schema-owner", "caller", "no-quiet-logs", "bypass"],
    )
    async def test_a_refusal_changes_nothing(
        self,
        product: Product,
        monkeypatch: pytest.MonkeyPatch,
        prepared: str,
        users: Mapping[str, str] | None,
        caller: str | None,
        refusal: str,
    ) -> None:
        s = product.database.schema
        await product.database.superuser_user.execute(
            prepared.format(s=s, password=product.password)
        )
        before = await product.state()
        if caller is not None:
            monkeypatch.setenv("LOOM_SUPERUSER_URL", product.login(caller).url)

        code, output = await product.run("bootstrap", users)

        assert code == 1
        assert re.search(refusal.format(s=s), output.strip())
        assert await product.state() == before

    async def test_with_rds_iam_the_logins_have_no_password_and_are_members_of_it(
        self, server: UserConnection, token_login: Product
    ) -> None:
        s = token_login.database.schema
        await server.execute("CREATE ROLE rds_iam")

        users = {"ro": "read", "rw": "write", "nightly": "read_all"}
        assert await token_login.run("bootstrap", users) == (0, "the schema is bootstrapped\n")

        superuser = token_login.database.superuser_user
        without_password = await superuser.scalars(_WITHOUT_PASSWORD, schema=s)
        logins = tuple(f"{s}_{suffix}" for suffix in ("migrator", "nightly", "ro", "rw"))
        assert without_password == logins
        memberships = await superuser.scalars(_MEMBERSHIPS, schema=s)
        assert {f"{login} in rds_iam" for login in logins} <= set(memberships)

    async def test_an_administrator_without_superuser_converges_and_keeps_no_membership(
        self,
        administrator: str,
        token_login: Product,
        product: Product,
        accounting_config: AccountingConfig,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        s = token_login.database.schema
        superuser = token_login.database.superuser_user
        done = (0, "the schema is bootstrapped\n")
        assert await token_login.run("bootstrap", {"ro": "read", "rw": "write"}) == done

        users = {"ro": "read", "rw": "read", "new": "write"}
        assert await token_login.run("bootstrap", users) == done

        memberships = await superuser.scalars(_MEMBERSHIPS, schema=s)
        assert f"{s}_new in {s}_writers" in memberships
        assert f"{s}_rw in {s}_writers" not in memberships
        assert await superuser.scalars(_OWN_GRANTS, admin=administrator) == ()
        borrowed = {"admin": administrator, "role": f"{s}_owner"}
        assert not await superuser.scalar(_CAN_ACT_AS, **borrowed)

        await superuser.execute(f"ALTER ROLE {s}_migrator PASSWORD '{product.password}'")
        application = StoreSchema.from_config(str(accounting_config(product.database, users=users)))
        await application.create_tables(product.database.migrator)
        monkeypatch.setenv("LOOM_VERIFY_URL", product.database.migrator)
        assert await product.run("verify", users) == (0, "")
        option = " WITH SET TRUE" if await superuser.scalar(_SERVER_VERSION) >= 160000 else ""
        await superuser.execute(f"GRANT {s}_readers TO {administrator}{option}")
        code, output = await product.run("verify", users)
        assert (code, output.count(f"{administrator} in {s}_readers")) == (1, 1)

        await superuser.execute(f"GRANT {s}_owner TO {administrator}{option}")
        assert await token_login.run("bootstrap", users) == done
        assert await superuser.scalar(_CAN_ACT_AS, **borrowed)

    async def test_an_administrator_creates_an_all_rows_user_only_from_postgres_16(
        self, administrator: str, token_login: Product
    ) -> None:
        superuser = token_login.database.superuser_user
        await superuser.execute(f"ALTER ROLE {administrator} BYPASSRLS")
        version = await superuser.scalar(_SERVER_VERSION)

        code, output = await token_login.run("bootstrap", {"nightly": "read_all"})

        if version >= 160000:
            assert (code, output) == (0, "the schema is bootstrapped\n")
        else:
            assert code == 1
            assert "must be superuser to create bypassrls users" in output

    async def test_the_logins_follow_the_store_login_method_both_ways(
        self,
        server: UserConnection,
        token_signer: None,
        product: Product,
        accounting_config: AccountingConfig,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        users = {"ro": "read", "rw": "write", "nightly": "read_all"}
        done = (0, "the schema is bootstrapped\n")
        superuser = product.database.superuser_user
        s = product.database.schema
        logins = tuple(f"{s}_{suffix}" for suffix in ("migrator", "nightly", "ro", "rw"))
        iam = {f"{login} in rds_iam" for login in logins}
        await server.execute("CREATE ROLE rds_iam")
        assert await product.run("bootstrap", users) == done
        application = StoreSchema.from_config(str(accounting_config(product.database, users=users)))
        await application.create_tables(product.database.migrator)

        with monkeypatch.context() as token:
            token.setenv("LOOM_SUPERUSER_URL", _without_password(product.database.superuser))
            with_token = replace(product, is_iam=True)
            assert await with_token.run("bootstrap", users) == done
            assert await superuser.scalars(_WITHOUT_PASSWORD, schema=s) == logins
            assert iam <= set(await superuser.scalars(_MEMBERSHIPS, schema=s))
            assert await with_token.run("verify", users) == (0, "")

        assert await product.run("bootstrap", users) == done
        assert await superuser.scalars(_WITHOUT_PASSWORD, schema=s) == ()
        assert not iam & set(await superuser.scalars(_MEMBERSHIPS, schema=s))
        assert await product.login("nightly").scalar("SELECT 1") == 1
        assert await product.run("verify", users) == (0, "")

    async def test_a_membership_in_rds_iam_it_cannot_remove_changes_nothing(
        self, server: UserConnection, product: Product
    ) -> None:
        s = product.database.schema
        await server.execute("CREATE ROLE rds_iam")
        assert (await product.run("bootstrap"))[0] == 0
        await product.database.superuser_user.execute(f"GRANT rds_iam TO {s}_readers")
        before = await product.state()

        code, output = await product.run("bootstrap")

        assert code == 1
        assert "remains a member of rds_iam" in output
        assert await product.state() == before

    async def test_functions_in_public_are_not_called(self, product: Product) -> None:
        await product.database.superuser_user.execute(
            *(
                f"CREATE FUNCTION public.{signature} RETURNS {result} LANGUAGE plpgsql "
                "AS $$ BEGIN RAISE EXCEPTION 'shadowed'; END $$"
                for signature, result in (
                    ("format(text, text)", "text"),
                    ("hashtextextended(text, integer)", "bigint"),
                )
            )
        )

        assert await product.run("bootstrap") == (0, "the schema is bootstrapped\n")

    async def test_rds_iam_without_its_role_changes_nothing(
        self, server: UserConnection, token_login: Product
    ) -> None:
        before = await token_login.state()

        code, output = await token_login.run("bootstrap")

        assert code == 1
        assert "the server has no role rds_iam" in output
        assert await token_login.state() == before

    async def test_no_password_is_sent_in_clear(self, product: Product) -> None:
        sent: list[tuple[str, str]] = []

        def record(_conn: Any, _cursor: Any, statement: str, parameters: Any, *_: Any) -> None:
            sent.append((statement, repr(parameters)))

        event.listen(Engine, "before_cursor_execute", record)
        try:
            assert (await product.run("bootstrap"))[0] == 0
        finally:
            event.remove(Engine, "before_cursor_execute", record)

        assert [statement for statement, _ in sent[:2]] == [ISOLATED_PATH, QUIET_LOGS]
        assert any("SCRAM-SHA-256$" in parameters for _, parameters in sent)
        assert product.password not in repr(sent)

    async def test_revoke_public_leaves_the_public_schema_to_its_grantees(
        self, product: Product, accounting_config: AccountingConfig
    ) -> None:
        application = StoreSchema.from_config(str(accounting_config(product.database)))
        config = replace(application.require_bootstrap("bootstraps"), revoke_public=True)
        superuser = make(DatabaseConfig, url=Dsn(product.database.superuser))

        passwords = dict.fromkeys(config.login_roles, product.password)
        await make(SchemaBootstrap, config=config).apply(superuser, passwords)

        assert not await product.database.superuser_user.scalar(
            "SELECT has_schema_privilege(:role, 'public', 'USAGE')",
            role=f"{product.database.schema}_ro",
        )
