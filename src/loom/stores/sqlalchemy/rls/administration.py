"""What every bootstrap does as an administrator: passwords, quiet logs and the schema's lock.

Passwords never reach the server: only SCRAM-SHA-256 verifiers computed on the
client do, and a transaction that sends them turns statement logging off before
anything else.
A bootstrap takes the schema's advisory lock before creating anything, the same
lock the revision lines and ``StoreSchema.create_tables`` take.

Passwords are not SASLprep-normalised: a password must already be in its
SASLprep normal form, which every ASCII password is.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import KW_ONLY, dataclass
from typing import Final

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.config import ConfigError
from loom.core.stores.catalog import DEFAULT_STORE_PATH
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.rls.config import POSTGRES_SCRAM_ITERATIONS, BootstrapConfig
from loom.stores.sqlalchemy.scoped_ddl import (
    DEFAULT_LOCK_TIMEOUT,
    LOCK_TIMEOUT,
    SCHEMA_LOCK,
    validate_timeout,
)

ISOLATED_PATH: Final = "SET LOCAL search_path = pg_catalog, pg_temp"
QUIET_LOGS: Final = (
    "SELECT set_config('log_statement', 'none', true), "
    "set_config('log_min_duration_statement', '-1', true), "
    "set_config('log_parameter_max_length', '0', true)"
)
_ISOLATED_PATH: Final = text(ISOLATED_PATH)
_QUIET_LOGS: Final = text(QUIET_LOGS)
_LOCK_TIMEOUT: Final = text(LOCK_TIMEOUT)
_SCHEMA_LOCK: Final = text(SCHEMA_LOCK)


@dataclass(frozen=True, slots=True)
class SchemaAdministration:
    """An administrator's work on one application schema.

    Attributes:
        config: The schema's declaration.
        lock_timeout: How long to wait for the schema's lock.
        path: The dotted store section named in validation errors.
        salt_factory: Supplies a fresh salt for each password verifier.
    """

    config: BootstrapConfig
    _: KW_ONLY
    lock_timeout: str = DEFAULT_LOCK_TIMEOUT
    path: str = DEFAULT_STORE_PATH
    salt_factory: Callable[[], bytes] = lambda: os.urandom(16)

    @staticmethod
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

    def require_valid(self) -> None:
        """Refuse an invalid name or lock timeout.

        Raises:
            ConfigError: Naming the store section and what is invalid.
        """
        try:
            self.config.validated()
            validate_timeout(self.lock_timeout)
        except ValueError as exc:
            raise ConfigError(f"{self.path}.schema: {exc}") from exc

    def verifiers(self, passwords: Mapping[str, str]) -> dict[str, str]:
        """The SCRAM verifier of each user's password."""
        return {
            user: self.scram_sha256_verifier(
                password, salt=self.salt_factory(), iterations=self.config.scram_iterations
            )
            for user, password in passwords.items()
        }

    @asynccontextmanager
    async def transaction(
        self, administrator: DatabaseConfig, *, is_quiet: bool = True, is_isolated: bool = False
    ) -> AsyncGenerator[AsyncConnection]:
        """One transaction holding the schema's lock.

        Args:
            administrator: The store section at the administrator's URL.
            is_quiet: Turn statement logging off first, which takes a superuser
                or ``SET`` on the logging parameters.
            is_isolated: Resolve every unqualified name in ``pg_catalog``, from the
                first statement on.
        """
        async with StoreEngine(administrator).connect() as connection, connection.begin():
            if is_isolated:
                await connection.execute(_ISOLATED_PATH)
            if is_quiet:
                await connection.execute(_QUIET_LOGS)
            await connection.execute(_LOCK_TIMEOUT, {"lock": self.lock_timeout})
            await connection.execute(_SCHEMA_LOCK, {"schema": self.config.schema})
            yield connection
