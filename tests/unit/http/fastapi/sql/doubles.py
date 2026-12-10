"""Factory signatures shared by the SQL endpoint tests."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.identity import Identity
from loom.core.observability.observability import Observability
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig, SqlEndpointConfig
from loom.core.tracing import set_trace_id
from loom.http.auth.abc import Authenticator
from loom.testing import make
from tests.helpers.authenticators import AcceptingAuthenticator
from tests.helpers.sql import READER_ROLE, FakeSqlExecutor

ROLE_BINDING = AcceptingAuthenticator(make(Identity, subject="stub-user"))
"""A mechanism supplied in code that binds the caller's roles."""

ROLELESS = AcceptingAuthenticator(make(Identity, subject="stub-user"), provides_roles=False)
"""A mechanism supplied in code that binds no role."""

SQL_PATH = "/sql/analytics"
"""The route the ``analytics`` connection is served on."""

SELECT_ONE = {"sql": "SELECT 1"}
"""The smallest body the SQL endpoint accepts."""

EXTERNAL_ENDPOINT = make(SqlEndpointConfig, enabled=True, auth="external")
"""An endpoint in the single-role ``auth: external`` shape."""

IDENTITY_ENDPOINT = make(SqlEndpointConfig, enabled=True, auth="identity")
"""An endpoint whose roles are bound to the verified caller identity."""

NO_OBSERVABILITY = Observability.noop()
"""The runtime of an endpoint whose spans no test reads."""

IDENTITY_SETTING = {"enabled": True, "auth": "identity"}
"""The YAML ``sql_endpoint`` of an endpoint binding its callers' identity."""

EXTERNAL_SETTING = {"enabled": True, "auth": "external"}
"""The YAML ``sql_endpoint`` of an endpoint whose operator authenticates callers."""

EXTERNAL_CONNECTION = make(
    SqlConnectionConfig,
    allowed_roles=(),
    default_role=READER_ROLE,
    sql_endpoint=EXTERNAL_ENDPOINT,
)
"""A connection serving that endpoint: an empty allowlist plus ``default_role``."""


class ExoticPoint:
    """A value msgspec cannot encode: the endpoint falls back to its ``str()``."""

    def __str__(self) -> str:
        return "point(1,2)"


class TraceChangingHandler(logging.Handler):
    """A log handler that changes the current trace id while an error is logged."""

    def emit(self, record: logging.LogRecord) -> None:
        if record.levelno >= logging.ERROR:
            set_trace_id("changed-by-the-log-handler")


class SqlApp(Protocol):
    """An app mounting the SQL endpoints *config* opts into, served by *executors*.

    The authentication runs *authenticator* and excludes the *excluded* paths.
    """

    def __call__(
        self,
        config: SqlConfig,
        executors: Mapping[str, FakeSqlExecutor] = ...,
        *,
        authenticator: Authenticator | None = ...,
        excluded: tuple[str, ...] = ...,
        observability: Observability = ...,
    ) -> FastAPI: ...


class ExternalClient(Protocol):
    """A client of the ``analytics`` endpoint in the ``auth: external`` shape, over *executor*."""

    def __call__(self, executor: FakeSqlExecutor, **connection: Any) -> TestClient: ...


class RolesApp(Protocol):
    """An app of the ``analytics`` endpoint binding roles to the caller, over *executor*."""

    def __call__(
        self,
        executor: FakeSqlExecutor,
        *,
        observability: Observability = ...,
        **connection: Any,
    ) -> FastAPI: ...


class RolesClient(Protocol):
    """A client of a :class:`RolesApp` whose every request is served as *identity*."""

    def __call__(
        self,
        executor: FakeSqlExecutor,
        *,
        identity: Identity,
        observability: Observability = ...,
        **connection: Any,
    ) -> TestClient: ...


class PostedResult(Protocol):
    """The response of the ``auth: external`` endpoint whose executor answers one *value*.

    The value fills the single row of a single ``v`` column of *column_type*.
    """

    def __call__(self, value: Any, column_type: str = ...) -> httpx.Response: ...


class AuthenticatedClient(Protocol):
    """A client of a :class:`RolesApp` whose callers *authenticator* verifies."""

    def __call__(self, executor: FakeSqlExecutor, authenticator: Authenticator) -> TestClient: ...


@dataclass(frozen=True, slots=True)
class RolelessMechanism:
    """An authentication mechanism that binds no role: its config, its code and its refusal."""

    rest_auth: dict[str, Any]
    authenticator: Authenticator | None
    reason: str


class SqlSection(Protocol):
    """The YAML ``sql`` section of one ``analytics`` connection serving *endpoint*.

    The connection is single-role (an empty allowlist plus ``default_role``)
    unless *overrides* say otherwise.
    """

    def __call__(self, endpoint: dict[str, Any], **overrides: Any) -> dict[str, Any]: ...


class PostSql(Protocol):
    """``client``'s answer to :data:`SELECT_ONE` posted to :data:`SQL_PATH`, *body* on top."""

    def __call__(self, client: TestClient, **body: Any) -> httpx.Response: ...
