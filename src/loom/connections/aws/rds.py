"""The RDS IAM token a database login uses as its password."""

from __future__ import annotations

import time
from threading import Lock
from typing import Final

from loom.connections.aws.clients import AwsClients
from loom.core.connections.aws import AwsClientConfig
from loom.core.connections.aws.config import RDS_IAM_USER
from loom.core.errors import InvalidValue

_REUSE_SECONDS: Final = 600
"""RDS accepts a token for 15 minutes; the rest covers clock skew and slow connects.

Measured by wall clock, as RDS does: a frozen Lambda stops a monotonic one.
"""
_POSTGRES_PORT: Final = 5432


class RdsAuthToken:
    """The IAM token of one database login, signed on demand and reused for 10 minutes.

    Args:
        config: Settings of the AWS client that signs.
        host: Host of the database instance, which the URL must name.
        port: Its port; ``None`` is Postgres's 5432.
        username: The database user the token logs in.

    Raises:
        InvalidValue: When there is no host or no user to sign for.
        MissingExtraError: When boto3 is not installed, naming the ``aws`` extra.
    """

    def __init__(
        self,
        config: AwsClientConfig,
        *,
        host: str | None,
        port: int | None,
        username: str | None,
    ) -> None:
        if not host:
            raise InvalidValue("rds_iam needs the database host in the URL")
        if not username:
            raise InvalidValue(RDS_IAM_USER)
        self._signer = AwsClients().client("rds", config)
        self._host = host
        self._port = port or _POSTGRES_PORT
        self._username = username
        self._lock = Lock()
        self._token = ""
        self._signed_at = 0.0

    @property
    def port(self) -> int:
        """The port the token is signed for, which the driver must dial."""
        return self._port

    def current(self) -> str:
        """Return the stored token while it is under 10 minutes old, else sign another.

        Threads asking at once get one new token.
        """
        with self._lock:
            now = time.time()
            if now - self._signed_at >= _REUSE_SECONDS:
                self._token = self._signer.generate_db_auth_token(
                    DBHostname=self._host, Port=self._port, DBUsername=self._username
                )
                self._signed_at = now
            return self._token


__all__ = ["RdsAuthToken"]
