"""The RDS IAM token a database login uses as its password."""

from __future__ import annotations

import time
from collections.abc import Callable
from threading import Lock
from typing import Final

from loom.connections.aws.clients import AwsClients
from loom.core.connections.aws import AwsClientConfig, AwsClientSource

_REUSE_SECONDS: Final = 600
"""RDS accepts a token for 15 minutes; the rest covers clock skew and slow connects."""
_POSTGRES_PORT: Final = 5432


class RdsAuthToken:
    """The IAM token of one database login, signed on demand and reused for 10 minutes.

    Args:
        config: Settings of the AWS client that signs.
        host: Host of the database instance.
        port: Its port; ``None`` is Postgres's 5432.
        username: The database user the token logs in.
        clients: What serves the ``rds`` client; a new :class:`AwsClients` when omitted.
        clock: The wall clock, in seconds; ``time.time`` when omitted. The token
            expires by wall clock, and a frozen Lambda stops a monotonic one.
    """

    def __init__(
        self,
        config: AwsClientConfig,
        *,
        host: str,
        port: int | None,
        username: str,
        clients: AwsClientSource | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._config = config
        self._host = host
        self._port = port or _POSTGRES_PORT
        self._username = username
        self._clients = clients or AwsClients()
        self._clock = clock or time.time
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

        Raises:
            MissingExtraError: When boto3 is not installed, naming the ``aws`` extra.
        """
        with self._lock:
            now = self._clock()
            if not self._token or now - self._signed_at >= _REUSE_SECONDS:
                signer = self._clients.client("rds", self._config)
                self._token = signer.generate_db_auth_token(
                    DBHostname=self._host, Port=self._port, DBUsername=self._username
                )
                self._signed_at = now
            return self._token


__all__ = ["RdsAuthToken"]
