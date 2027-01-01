"""REST routes and the REST adapter run as the request's caller, passed explicitly.

Each REST entry point reads the request's caller once, at the boundary (the
lock of a private route verifies it), and passes it to the executor, which
starts its delegation: an unauthenticated request runs as an explicit
``ANONYMOUS`` caller (T02 security F3), not with no caller.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import (
    Identity,
)
from loom.core.use_case.factory import UseCaseFactory
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.runtime import CompiledApi
from loom.rest._compiler import RestInterfaceCompiler
from loom.rest._selection import RouteSources
from loom.rest.model import RestApiDefaults
from loom.testing import make

from .doubles import ALICE, CALLERS, AcmeAuthenticator, AcmeRoutes, as_caller


@pytest.fixture
def acme_api(factory: UseCaseFactory, compiler: UseCaseCompiler) -> CompiledApi:
    """The compiled ``AcmeRoutes`` of an application that does not authenticate."""
    routes = RestInterfaceCompiler(compiler).compile_selection(
        RouteSources.from_interfaces(python=[AcmeRoutes]).select_routes()
    )
    return make(
        CompiledApi,
        routes=tuple(routes),
        factory=factory,
        executor=UseCaseExecutor(compiler),
        defaults=make(RestApiDefaults),
        authenticates=False,
    )


@pytest.fixture
def client(acme_api: CompiledApi) -> Callable[..., TestClient]:
    """A FastAPI application serving ``AcmeRoutes`` behind a transport authenticating as given."""

    def serve(caller: Identity | None) -> TestClient:
        return TestClient(as_caller(acme_api.mount_fastapi(), caller))  # type: ignore[arg-type]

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

    def test_runs_as_the_caller_its_lock_verified(self, acme_api: CompiledApi) -> None:
        app = replace(acme_api, authenticates=True).mount_fastapi()
        served = AuthenticationMiddleware(app, authenticator=AcmeAuthenticator(ALICE))

        response = TestClient(served).get("/acme/")  # type: ignore[arg-type]

        assert response.json() == {
            "built_as": ALICE.subject,
            "runs_as": ALICE.subject,
            "same_execution": True,
            "ambient": ALICE.subject,
        }
