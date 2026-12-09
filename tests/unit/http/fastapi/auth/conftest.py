"""Fixtures shared by the FastAPI authentication wiring tests."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi import FastAPI

from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.testing import make
from tests.helpers.authenticators import RefusingAuthenticator
from tests.helpers.composition import NO_DOCS, ProjectFactory, signed_cursors
from tests.unit.http.doubles import JwtSection
from tests.unit.http.fastapi.auth.doubles import (
    METRICS_PATH,
    ExcludingApp,
    UnresolvedClaimsProject,
)


@pytest.fixture
def excluding_app() -> ExcludingApp:
    def build(*excluded: str) -> FastAPI:
        app = FastAPI()
        make(
            ResolvedAuth,
            authenticator=RefusingAuthenticator(),
            exclude_paths=excluded,
            jwt_config=None,
        ).mount(app)
        return app

    return build


@pytest.fixture
def tenant_route_app(excluding_app: ExcludingApp) -> FastAPI:
    """``GET /{tenant}`` behind authentication that excludes :data:`METRICS_PATH`."""
    app = excluding_app(METRICS_PATH)

    @app.get("/{tenant}")
    async def tenant(tenant: str) -> dict[str, str]:
        return {"tenant": tenant}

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
