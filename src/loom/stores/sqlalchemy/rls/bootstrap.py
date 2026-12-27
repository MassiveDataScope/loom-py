"""Install the static guard of one application schema and configure it from bound data.

No SQL is built from the product's declaration: the guard revisions are static
files pinned by digest, and every name reaches Postgres as a bound parameter
that the guard quotes itself. Passwords never reach the server: only
SCRAM-SHA-256 verifiers computed on the client do, and the transaction turns
statement logging off before sending them. The bootstrap takes the schema's
advisory lock before creating anything, the same lock the revision lines
and ``StoreSchema.create_tables`` take, and re-verifies the guard before it commits.

Passwords are not SASLprep-normalised: a password must already be in its
SASLprep normal form, which every ASCII password is.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
from collections.abc import Callable, Mapping
from dataclasses import KW_ONLY, dataclass
from typing import Any, Final

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.config import ConfigError
from loom.core.stores.catalog import DEFAULT_STORE_PATH
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.rls.config import POSTGRES_SCRAM_ITERATIONS, BootstrapConfig
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS, GuardRevisions, preflight_sql
from loom.stores.sqlalchemy.rls.integrity import GuardCatalog
from loom.stores.sqlalchemy.scoped_ddl import (
    DEFAULT_LOCK_TIMEOUT,
    LOCK_TIMEOUT,
    SCHEMA_LOCK,
    validate_timeout,
)

MIN_SERVER_VERSION_NUM: Final = 140000

QUIET_LOGS: Final = (
    "SELECT set_config('log_statement', 'none', true), "
    "set_config('log_min_duration_statement', '-1', true), "
    "set_config('log_parameter_max_length', '0', true)"
)
INSTALLER: Final = "SELECT current_user"
CREATE_GUARD: Final = "SELECT pg_temp.loom_create_guard($1, $2)"
INSTALL_PATH: Final = (
    "SELECT set_config('search_path', quote_ident($1) || ', pg_catalog, pg_temp', true), "
    "set_config($1 || '.installing', 'on', true)"
)
APPLIED_REVISIONS: Final = "SELECT n, sha256 FROM revision ORDER BY n"
RECORD_REVISION: Final = "INSERT INTO revision (n, sha256) VALUES ($1, $2)"
CONFIGURE: Final = "SELECT configure($1::jsonb)"
SET_PASSWORD: Final = "SELECT set_password_verifier($1, $2)"  # noqa: S105
_QUIET_LOGS: Final = text(QUIET_LOGS)
_INSTALLER: Final = text(INSTALLER)
_LOCK_TIMEOUT: Final = text(LOCK_TIMEOUT)
_SCHEMA_LOCK: Final = text(SCHEMA_LOCK)


def scram_sha256_verifier(
    password: str, *, salt: bytes, iterations: int = POSTGRES_SCRAM_ITERATIONS
) -> str:
    """Return the ``SCRAM-SHA-256$iter:salt$stored_key:server_key`` verifier Postgres stores."""
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    encode = base64.b64encode
    return (
        f"SCRAM-SHA-256${iterations}:{encode(salt).decode()}$"
        f"{encode(stored_key).decode()}:{encode(server_key).decode()}"
    )


@dataclass(frozen=True, slots=True)
class GuardBootstrap:
    """Install and configure an application schema's guard.

    Attributes:
        config: The schema's guard declaration.
        lock_timeout: How long to wait for the schema's lock.
        path: The dotted store section named in validation errors.
        revisions: The guard revisions to install, all the released ones by default.
        salt_factory: Supplies a fresh salt for each password verifier.
    """

    config: BootstrapConfig
    _: KW_ONLY
    lock_timeout: str = DEFAULT_LOCK_TIMEOUT
    path: str = DEFAULT_STORE_PATH
    revisions: GuardRevisions = GUARD_REVISIONS
    salt_factory: Callable[[], bytes] = lambda: os.urandom(16)

    async def apply(self, superuser: DatabaseConfig, passwords: Mapping[str, str]) -> None:
        """Install or upgrade the schema's guard and configure it in one transaction.

        *superuser* is the store section at the superuser's URL
        (:meth:`~loom.core.stores.database.DatabaseConfig.with_url`), so the
        bootstrap connects with the store's driver arguments.

        Raises:
            ConfigError: When a name or the lock timeout is invalid, the server
                refuses to create the event triggers (superuser or ``rds_superuser``
                needed), the guard holds revisions this release does not know, or
                the guard differs from the released one before commit.
        """
        self.config.require_guard()
        try:
            self.config.validated()
            validate_timeout(self.lock_timeout)
        except ValueError as exc:
            raise ConfigError(f"{self.path}.schema: {exc}") from exc
        verifiers = {
            user: scram_sha256_verifier(
                password, salt=self.salt_factory(), iterations=self.config.scram_iterations
            )
            for user, password in passwords.items()
        }
        async with StoreEngine(superuser).connect() as connection, connection.begin():
            await connection.execute(_QUIET_LOGS)
            await connection.execute(_LOCK_TIMEOUT, {"lock": self.lock_timeout})
            await connection.execute(_SCHEMA_LOCK, {"schema": self.config.schema})
            raw = await connection.get_raw_connection()
            driver = raw.driver_connection
            if driver is None:
                raise ConfigError("the database connection exposes no driver connection")
            await self._create_guard(driver)
            await self._install(driver, verifiers)
            await self._reverify(connection)

    async def _create_guard(self, driver: Any) -> None:
        await driver.execute(preflight_sql())
        try:
            await driver.execute(CREATE_GUARD, self.config.require_guard(), MIN_SERVER_VERSION_NUM)
        except Exception as exc:
            if _is_event_trigger_privilege_error(exc):
                raise ConfigError(
                    f"bootstrap of {self.config.schema} needs superuser or rds_superuser: {exc}"
                ) from exc
            raise

    async def _install(self, driver: Any, verifiers: Mapping[str, str]) -> None:
        await driver.execute(INSTALL_PATH, self.config.require_guard())
        applied = {row["n"]: row["sha256"] for row in await driver.fetch(APPLIED_REVISIONS)}
        for revision in self.revisions.pending(applied):
            await driver.execute(revision.sql())
            await driver.execute(RECORD_REVISION, revision.number, revision.sha256)
        await driver.execute(CONFIGURE, json.dumps(self.config.document()))
        for user, verifier in verifiers.items():
            await driver.execute(SET_PASSWORD, user, verifier)

    async def _reverify(self, connection: AsyncConnection) -> None:
        guard = self.config.require_guard()
        installer = str((await connection.execute(_INSTALLER)).scalar())
        catalog = await GuardCatalog.read(connection, guard)
        problems = catalog.problems(
            owner=self.config.roles.owner, installer=installer, revisions=self.revisions
        )
        if problems:
            details = "; ".join(f"{p.check} {p.subject}: {p.actual}" for p in problems)
            raise ConfigError(f"the guard {guard} differs from the released one: {details}")


def _is_event_trigger_privilege_error(exc: Exception) -> bool:
    return "event trigger" in str(exc).lower() and getattr(exc, "sqlstate", "") == "42501"
