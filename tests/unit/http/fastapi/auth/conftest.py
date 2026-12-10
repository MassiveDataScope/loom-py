"""Fixtures shared by the FastAPI authentication wiring tests."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi import FastAPI
from starlette.routing import BaseRoute

from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.auth.exclusions import AuthExclusions
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.testing import make
from tests.helpers.authenticators import RefusingAuthenticator
from tests.helpers.composition import NO_DOCS, ProjectFactory, signed_cursors
from tests.unit.http.doubles import JwtSection
from tests.unit.http.fastapi.auth.doubles import METRICS_PATH, UnresolvedClaimsProject


@pytest.fixture
def exclusions() -> AuthExclusions:
    """The exclusions of an operator who lists :data:`METRICS_PATH`."""
    return AuthExclusions((METRICS_PATH,))


@pytest.fixture
def guarded_app(exclusions: AuthExclusions) -> FastAPI:
    """An application authenticating every request but :func:`exclusions`."""
    app = FastAPI()
    make(
        ResolvedAuth, authenticator=RefusingAuthenticator(), exclusions=exclusions, jwt_config=None
    ).mount(app, ())
    return app


@pytest.fixture
def tenant_route_app(guarded_app: FastAPI) -> FastAPI:
    """``GET /{tenant}`` behind authentication that excludes :data:`METRICS_PATH`."""

    @guarded_app.get("/{tenant}")
    async def tenant(tenant: str) -> dict[str, str]:
        return {"tenant": tenant}

    return guarded_app


@pytest.fixture
def shared_literal_app(guarded_app: FastAPI, second_route: BaseRoute) -> FastAPI:
    """``GET`` :data:`METRICS_PATH` and *second_route* there, behind authentication excluding it."""

    @guarded_app.get(METRICS_PATH)
    async def scrape() -> str:
        return "ok"

    guarded_app.router.routes.append(second_route)
    return guarded_app


@pytest.fixture
def authentication_class() -> type[AuthenticationMiddleware]:
    """The authentication middleware class a hand-built application mounts."""
    return AuthenticationMiddleware


@pytest.fixture
def unguarded_app() -> FastAPI:
    """An application that mounts no authentication middleware."""
    return FastAPI()


@pytest.fixture
def copied_list_app(authentication_class: type[AuthenticationMiddleware]) -> FastAPI:
    """An application whose authentication was given a copy of the paths, not the object."""
    app = FastAPI()
    app.add_middleware(
        authentication_class,
        authenticator=RefusingAuthenticator(),
        exclude_paths=(METRICS_PATH,),
    )
    return app


@pytest.fixture
def unresolved_claims_project(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    jwt_section: JwtSection,
    fixture_project: ProjectFactory,
) -> UnresolvedClaimsProject:
    """Projects whose JWT claims resolve to nothing, composed under ``LOOM_ENV=development``."""
    monkeypatch.setenv("LOOM_ENV", "development")
    monkeypatch.delenv("NOPE_AUD", raising=False)
    monkeypatch.delenv("NOPE_ISS", raising=False)

    def write(
        silenced: tuple[str, ...] = (), unresolved: tuple[str, ...] = ("audience", "issuer")
    ) -> str:
        claims = {"audience": "${oc.env:NOPE_AUD,null}", "issuer": "${oc.env:NOPE_ISS,null}"}
        jwt = jwt_section(
            **{
                claim: placeholder if claim in unresolved else f"declared-{claim}"
                for claim, placeholder in claims.items()
            }
        )
        return fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt}},
            settings=signed_cursors(tmp_path),
            sections={"checks": {"silenced": list(silenced)}},
        )

    return write
