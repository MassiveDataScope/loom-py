"""REST routes and the REST adapter run as the request's caller, passed explicitly.

Each REST entry point reads the request's caller once, at the boundary (the
lock of a private route verifies it), and passes it to the executor, which
starts its delegation: an unauthenticated request runs as an explicit
``ANONYMOUS`` caller (T02 security F3), not with no caller.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import (
    Identity,
)
from loom.core.observability.observability import Observability
from loom.core.use_case.factory import UseCaseFactory
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi._rest.router import FastAPIRouter
from loom.rest._compiler import RestInterfaceCompiler
from loom.rest._selection import RouteSources

from .doubles import ALICE, CALLERS, AcmeAuthenticator, AcmeRoutes, as_caller


@pytest.fixture
def client(factory: UseCaseFactory, compiler: UseCaseCompiler) -> Callable[..., TestClient]:
    """A FastAPI application serving ``AcmeRoutes`` behind a transport authenticating as given."""

    def serve(caller: Identity | None) -> TestClient:
        app = FastAPI()
        routes = RestInterfaceCompiler(compiler).compile_selection(
            RouteSources.from_interfaces(python=[AcmeRoutes]).select_routes()
        )
        FastAPIRouter(
            app, factory, UseCaseExecutor(compiler), Observability.noop(), authenticates=False
        ).mount(routes)
        return TestClient(as_caller(app, caller))  # type: ignore[arg-type]

    return serve


class TestRestRoute:
    @CALLERS
    def test_builds_and_runs_inside_one_execution_as_the_request_caller(
        self, client: Callable[..., TestClient], caller: Identity | None, subject: str
    ) -> None:
        response = client(caller).get("/acme/")

        assert response.status_code == 200
        assert response.json() == {
            "built_as": subject,
            "runs_as": subject,
            "same_execution": True,
            "ambient": subject,
        }


class TestPrivateRoute:
    """The lock of a private route verifies the caller the use case then runs as."""

    def test_runs_as_the_caller_its_lock_verified(
        self, factory: UseCaseFactory, compiler: UseCaseCompiler
    ) -> None:
        app = FastAPI()
        routes = RestInterfaceCompiler(compiler).compile_selection(
            RouteSources.from_interfaces(python=[AcmeRoutes]).select_routes()
        )
        FastAPIRouter(
            app, factory, UseCaseExecutor(compiler), Observability.noop(), authenticates=True
        ).mount(routes)
        served = AuthenticationMiddleware(app, authenticator=AcmeAuthenticator(ALICE))

        response = TestClient(served).get("/acme/")  # type: ignore[arg-type]

        assert response.json() == {
            "built_as": ALICE.subject,
            "runs_as": ALICE.subject,
            "same_execution": True,
            "ambient": ALICE.subject,
        }
