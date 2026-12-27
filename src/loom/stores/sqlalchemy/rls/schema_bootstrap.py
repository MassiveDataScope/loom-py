"""Create the roles and the empty schema of an application without ``schema.guard``.

It prepares a Postgres for ``upgrade head``; the migration creates the tables and
grants on them. The logins follow the store's login method: with ``rds_iam`` they
are members of the ``rds_iam`` role and have no password, else they take the
given passwords and are not members of it. No SQL is built from the product's
declaration: every name reaches Postgres inside a bound JSON document that ``format('%I')``
quotes.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import KW_ONLY, asdict, dataclass
from typing import Any, Final

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.config import ConfigError
from loom.core.stores.catalog import DEFAULT_STORE_PATH
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy.rls.administration import SchemaAdministration
from loom.stores.sqlalchemy.rls.config import BootstrapConfig
from loom.stores.sqlalchemy.rls.table_protection import SET_DECLARATION_CLAUSE
from loom.stores.sqlalchemy.scoped_ddl import DEFAULT_LOCK_TIMEOUT

_INSUFFICIENT_PRIVILEGE: Final = "42501"
_IAM_ROLE: Final = "rds_iam"
_ROLE_EXISTS: Final = "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :role)"
_EXISTING_ROLES: Final = (
    "SELECT rolname, rolcanlogin, rolbypassrls, rolinherit, rolsuper, rolcreaterole, "
    "rolcreatedb, rolreplication FROM pg_roles "
    "WHERE rolname = ANY(CAST(:names AS text[])) ORDER BY rolname"
)
_SCHEMA_OWNER: Final = (
    "SELECT r.rolname FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner "
    "WHERE n.nspname = :schema"
)
_BOOTSTRAP: Final = """
DO $$
DECLARE
  declaration jsonb := current_setting('loom.table.declaration')::jsonb;
  app text := declaration->>'schema';
  owner text := declaration->>'owner';
  item record;
  held record;
  is_borrowed boolean;
  is_16 boolean := current_setting('server_version_num')::int >= 160000;
BEGIN
  IF is_16 THEN
    PERFORM set_config('createrole_self_grant', '', true);
  END IF;
  FOR item IN SELECT * FROM jsonb_to_recordset(declaration->'roles')
      AS r(name text, login boolean, bypassrls boolean, inherit boolean) LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = item.name) THEN
      EXECUTE format('CREATE ROLE %I %s %s %s', item.name,
        CASE WHEN item.login THEN 'LOGIN' ELSE 'NOLOGIN' END,
        CASE WHEN item.bypassrls THEN 'BYPASSRLS' ELSE 'NOBYPASSRLS' END,
        CASE WHEN item.inherit THEN 'INHERIT' ELSE 'NOINHERIT' END);
    END IF;
  END LOOP;
  FOR item IN SELECT * FROM jsonb_to_recordset(declaration->'memberships')
      AS m(role text, member text, wanted boolean) LOOP
    IF item.wanted THEN
      EXECUTE format('GRANT %I TO %I', item.role, item.member);
      CONTINUE;
    END IF;
    CONTINUE WHEN NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = item.role);
    IF is_16 THEN
      FOR held IN SELECT g.rolname AS grantor FROM pg_auth_members am
          JOIN pg_roles r ON r.oid = am.roleid
          JOIN pg_roles m ON m.oid = am.member
          JOIN pg_roles g ON g.oid = am.grantor
          WHERE r.rolname = item.role AND m.rolname = item.member LOOP
        EXECUTE format('REVOKE %I FROM %I GRANTED BY %I', item.role, item.member, held.grantor);
      END LOOP;
    ELSIF EXISTS (SELECT 1 FROM pg_auth_members am
        JOIN pg_roles r ON r.oid = am.roleid
        JOIN pg_roles m ON m.oid = am.member
        WHERE r.rolname = item.role AND m.rolname = item.member) THEN
      EXECUTE format('REVOKE %I FROM %I', item.role, item.member);
    END IF;
    IF pg_has_role(item.member, item.role, 'MEMBER') THEN
      RAISE EXCEPTION '% remains a member of %', item.member, item.role
        USING ERRCODE = 'insufficient_privilege';
    END IF;
  END LOOP;
  is_borrowed := NOT pg_has_role(owner, CASE WHEN is_16 THEN 'SET' ELSE 'MEMBER' END);
  IF is_borrowed THEN
    EXECUTE format('GRANT %I TO %I', owner, current_user);
  END IF;
  IF to_regnamespace(quote_ident(app)) IS NULL THEN
    EXECUTE format('CREATE SCHEMA %I AUTHORIZATION %I', app, owner);
  END IF;
  EXECUTE format('SET LOCAL ROLE %I', owner);
  FOR item IN SELECT value AS name FROM jsonb_array_elements_text(declaration->'usage') LOOP
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', app, item.name);
  END LOOP;
  RESET ROLE;
  IF is_borrowed THEN
    EXECUTE format('REVOKE %I FROM %I', owner, current_user);
  END IF;
  FOR item IN SELECT value AS name FROM jsonb_array_elements_text(declaration->'logins') LOOP
    EXECUTE format('ALTER ROLE %I SET search_path = %I', item.name, app);
  END LOOP;
  EXECUTE format('ALTER ROLE %I SET role = %I', declaration->>'migrator', owner);
  IF (declaration->>'revoke_public')::boolean THEN
    EXECUTE 'REVOKE ALL ON SCHEMA public FROM PUBLIC';
  END IF;
  FOR item IN SELECT key AS name, value AS verifier
      FROM jsonb_each_text(declaration->'passwords') LOOP
    EXECUTE format('ALTER ROLE %I PASSWORD %L', item.name, item.verifier);
  END LOOP;
END $$
"""


@dataclass(frozen=True, slots=True)
class _Role:
    """A database role the schema needs, with the attributes it must have."""

    name: str
    login: bool = False
    bypassrls: bool = False
    inherit: bool = True

    def differences(self, found: Any) -> list[str]:
        """The attributes of the existing role ``found`` that are not these."""
        attributes = (
            ("LOGIN", found.rolcanlogin, self.login),
            ("BYPASSRLS", found.rolbypassrls, self.bypassrls),
            ("INHERIT", found.rolinherit, self.inherit),
            ("SUPERUSER", found.rolsuper, False),
            ("CREATEROLE", found.rolcreaterole, False),
            ("CREATEDB", found.rolcreatedb, False),
            ("REPLICATION", found.rolreplication, False),
        )
        return [
            attribute if is_held else f"NO{attribute}"
            for attribute, is_held, is_wanted in attributes
            if is_held != is_wanted
        ]


@dataclass(frozen=True, slots=True)
class SchemaBootstrap:
    """Create the roles and the empty schema of an application without ``schema.guard``.

    Attributes:
        config: The schema's declaration, without a guard.
        lock_timeout: How long to wait for the schema's lock.
    """

    config: BootstrapConfig
    _: KW_ONLY
    lock_timeout: str = DEFAULT_LOCK_TIMEOUT

    async def apply(self, administrator: DatabaseConfig, passwords: Mapping[str, str]) -> None:
        """Create what is missing and converge the rest in one transaction.

        An administrator that is not a superuser acts as the owner for the schema
        statements through a membership it grants itself and revokes before the
        commit. It creates the owner, migrator, groups, users and schema that do
        not exist, sets the declared users' memberships and the logins'
        ``search_path``. With ``rds_iam`` it makes each login a member of
        ``rds_iam`` and clears its password; else it takes each login out of
        ``rds_iam`` and sets the given passwords. A user removed from the
        declaration is left as it is, and no table is created or granted.

        Args:
            administrator: The store section at an administrator's URL; its
                ``rds_iam`` is also how the logins it creates log in.
            passwords: The password of every login, by role name; none with
                ``rds_iam``.

        Raises:
            ConfigError: When the schema declares a guard, a name or the lock
                timeout is invalid, a login's password is missing, a password
                names no declared login or comes with ``rds_iam``, the server has
                no ``rds_iam`` role to grant, an existing role has other
                attributes, the schema has another owner, a membership it must
                remove stays, or the caller may not do this.
        """
        administration = SchemaAdministration(self.config, lock_timeout=self.lock_timeout)
        is_iam = administrator.rds_iam is not None
        self._require_applicable(passwords, is_iam=is_iam)
        administration.require_valid()
        declaration = self._declaration(administration.verifiers(passwords), is_iam=is_iam)
        try:
            async with administration.transaction(
                administrator, is_quiet=bool(passwords), is_isolated=True
            ) as connection:
                if is_iam:
                    await self._require_iam_role(connection)
                await self._require_adoptable(connection)
                await connection.execute(SET_DECLARATION_CLAUSE, {"declaration": declaration})
                await connection.execute(text(_BOOTSTRAP))
        except DBAPIError as exc:
            if getattr(exc.orig, "sqlstate", None) != _INSUFFICIENT_PRIVILEGE:
                raise
            raise ConfigError(
                f"bootstrap of {self.config.schema} was refused: {exc.orig}. It takes a superuser, "
                "or an administrator with CREATEROLE and CREATE on the database, SET on the "
                "logging parameters when it sends passwords, BYPASSRLS for read_all or "
                "write_all users (before PostgreSQL 16 only a superuser creates those), "
                "ADMIN OPTION on rds_iam with rds_iam and, from PostgreSQL 16, ADMIN OPTION "
                "on the roles that already exist"
            ) from exc.orig

    def _require_applicable(self, passwords: Mapping[str, str], *, is_iam: bool) -> None:
        if self.config.is_guarded:
            raise ConfigError(
                f"schema {self.config.schema!r} declares schema.guard: its bootstrap is the guard's"
            )
        if is_iam and passwords:
            raise ConfigError(
                f"{DEFAULT_STORE_PATH} declares rds_iam: its logins have no password, "
                "so none is taken"
            )
        mismatched = sorted(set(passwords) ^ set(self.config.login_roles))
        if mismatched and not is_iam:
            raise ConfigError(
                f"schema {self.config.schema!r} takes one password for each login and no other; "
                f"missing or unknown: {', '.join(mismatched)}"
            )

    async def _require_iam_role(self, connection: AsyncConnection) -> None:
        if not (await connection.execute(text(_ROLE_EXISTS), {"role": _IAM_ROLE})).scalar():
            raise ConfigError(
                f"{DEFAULT_STORE_PATH} declares rds_iam, but the server has no role {_IAM_ROLE} to "
                "grant to the logins: RDS creates it on an instance with IAM authentication"
            )

    async def _require_adoptable(self, connection: AsyncConnection) -> None:
        """Refuse an existing role or schema that is not what the declaration would create."""
        wanted = {role.name: role for role in self._roles()}
        rows = await connection.execute(text(_EXISTING_ROLES), {"names": list(wanted)})
        refused = [
            f"role {row.rolname} exists with {', '.join(differences)}"
            for row in rows
            if (differences := wanted[row.rolname].differences(row))
        ]
        schema = self.config.schema
        owner = (await connection.execute(text(_SCHEMA_OWNER), {"schema": schema})).scalar()
        if owner not in (None, self.config.roles.owner):
            refused.append(f"schema {schema} is owned by {owner}, not {self.config.roles.owner}")
        if refused:
            raise ConfigError(
                f"bootstrap of {schema} changes no existing role attribute or schema owner: "
                f"{'; '.join(refused)}"
            )

    def _roles(self) -> list[_Role]:
        config = self.config
        return [
            _Role(config.roles.owner),
            _Role(config.roles.migrator, login=True, inherit=False),
            _Role(config.names.readers),
            _Role(config.names.writers),
            *(
                _Role(name, login=user.login, bypassrls=user.reaches_all_rows)
                for name, user in config.database_users.items()
            ),
        ]

    def _declaration(self, verifiers: Mapping[str, str], *, is_iam: bool) -> str:
        config = self.config
        owner, migrator = config.roles.owner, config.roles.migrator
        readers, writers = config.names.readers, config.names.writers
        memberships = [{"role": owner, "member": migrator, "wanted": True}]
        for name, user in config.database_users.items():
            groups = config.groups_of(user.access)
            memberships += [
                {"role": group, "member": name, "wanted": group in groups}
                for group in (readers, writers)
            ]
        memberships += [
            {"role": _IAM_ROLE, "member": login, "wanted": is_iam} for login in config.login_roles
        ]
        cleared = dict.fromkeys(config.login_roles) if is_iam else {}
        return json.dumps(
            {
                "schema": config.schema,
                "owner": owner,
                "migrator": migrator,
                "roles": [asdict(role) for role in self._roles()],
                "memberships": memberships,
                "usage": [readers, writers, *config.all_rows_users],
                "logins": config.login_roles,
                "revoke_public": config.revoke_public,
                "passwords": cleared | dict(verifiers),
            }
        )
