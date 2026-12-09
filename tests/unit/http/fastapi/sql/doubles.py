"""Factory signatures shared by the SQL endpoint tests."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.identity import Identity
from loom.core.observability.observability import Observability
from loom.core.stores.sql.abc import SqlQueryResult
from loom.core.stores.sql.config import SqlConfig
from loom.http.auth.abc import Authenticator
from tests.helpers.sql import FakeSqlExecutor

ROLES_CLAIM = "loom_sql_roles"
"""The claim the SQL tests' tokens carry the caller's roles in."""

ROLE_A = "role_viz_reader"
ROLE_B = "role_viz_sales"


class SqlApp(Protocol):
    """An app mounting the SQL endpoints *config* opts into, served by *executors*."""

    def __call__(
        self,
        config: SqlConfig,
        executors: Mapping[str, FakeSqlExecutor] = ...,
        *,
        authenticator: Authenticator | None = ...,
        observability: Observability | None = ...,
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
        observability: Observability | None = ...,
        **connection: Any,
    ) -> FastAPI: ...


class RolesClient(Protocol):
    """A client of a :class:`RolesApp` whose every request is served as *identity*."""

    def __call__(
        self,
        executor: FakeSqlExecutor,
        *,
        identity: Identity,
        observability: Observability | None = ...,
        **connection: Any,
    ) -> TestClient: ...


class PostedResult(Protocol):
    """The response of the ``auth: external`` endpoint whose executor answers *result*."""

    def __call__(self, result: SqlQueryResult) -> httpx.Response: ...


class AuthenticatedClient(Protocol):
    """A client of a :class:`RolesApp` whose callers *authenticator* verifies."""

    def __call__(self, executor: FakeSqlExecutor, authenticator: Authenticator) -> TestClient: ...
