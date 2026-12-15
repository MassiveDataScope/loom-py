"""Documentation authentication and CORS validation in ``create_app``."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from loom.core.config.errors import ConfigError
from loom.http.fastapi.app import create_app
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.helpers.openapi import AppSurface
from tests.unit.http.doubles import JwtSection

_OPENAPI = "/openapi.json"


class TestDocumentationAuthentication:
    def test_a_catch_all_route_leaves_the_documentation_public_and_itself_private(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """``GET /{tenant}`` never serves ``/openapi.json``: the route matched decides."""
        config_path = fixture_project(
            rest={"auth": {"jwt": jwt_section()}}, prefix="/", route_path="/{tenant}"
        )
        with TestClient(create_app(config_path)) as client:
            statuses = (client.get(_OPENAPI).status_code, client.get("/acme").status_code)

        assert statuses == (200, 401)

    @pytest.mark.parametrize(
        ("docs_public", "status"),
        [pytest.param(True, 200, id="public"), pytest.param(False, 401, id="private")],
    )
    @pytest.mark.parametrize(
        "path",
        [
            pytest.param(_OPENAPI, id="schema"),
            pytest.param("/docs", id="docs"),
            pytest.param("/redoc", id="redoc"),
            pytest.param("/docs/oauth2-redirect", id="oauth2-redirect"),
        ],
    )
    def test_the_docs_public_setting_decides_whether_the_schema_needs_credentials(
        self,
        docs_public: bool,
        status: int,
        path: str,
        fixture_project: ProjectFactory,
        jwt_section: JwtSection,
    ) -> None:
        """``app.rest.docs_public`` opens or locks the schema, the pages and the OAuth2 redirect."""
        rest = {"docs_public": docs_public, "auth": {"jwt": jwt_section()}}
        app = create_app(fixture_project(rest=rest))

        with TestClient(app) as client:
            reply = client.get(path)

        assert reply.status_code == status

    def test_the_openapi_url_can_be_switched_off(self, fixture_project: ProjectFactory) -> None:
        """An operator disabling the docs must also be able to withhold the schema."""
        config_path = fixture_project(
            rest=NO_DOCS,
        )
        app = create_app(config_path)
        assert _OPENAPI not in AppSurface(app).paths()

    @pytest.mark.parametrize(
        ("rest", "path", "status"),
        [
            pytest.param({"docs_url": None}, "/openapi.json", 401, id="no-docs-schema-locked"),
            pytest.param({"docs_url": None}, "/redoc", 401, id="no-docs-redoc-locked"),
            pytest.param(
                {"docs_url": None}, "/docs/oauth2-redirect", 404, id="no-docs-redirect-unserved"
            ),
            pytest.param({"openapi_url": None}, "/docs", 404, id="no-schema-docs-unserved"),
        ],
    )
    def test_locked_documentation_starts_with_any_page_switched_off(
        self,
        rest: dict[str, Any],
        path: str,
        status: int,
        fixture_project: ProjectFactory,
        jwt_section: JwtSection,
    ) -> None:
        """Only the pages FastAPI mounted are locked, so a ``null`` URL never stops start-up."""
        config_path = fixture_project(
            rest={**rest, "docs_public": False, "auth": {"jwt": jwt_section()}}
        )

        with TestClient(create_app(config_path)) as client:
            reply = client.get(path)

        assert reply.status_code == status

    def test_switched_off_documentation_opens_no_path(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """A business route at ``/docs`` needs a token once the docs are switched off."""
        config_path = fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt_section()}}, prefix="/docs", route_path=""
        )

        with TestClient(create_app(config_path)) as client:
            status = client.get("/docs").status_code

        assert status == 401


class TestCorsCredentialsAtStartup:
    def test_a_wildcard_cors_with_credentials_aborts_startup(
        self, fixture_project: ProjectFactory
    ) -> None:
        """The combination Starlette silently turns into 'any origin, with cookies'."""
        config_path = fixture_project(
            rest={"cors": {"allow_origins": ["*"], "allow_credentials": True}},
        )
        with pytest.raises(ConfigError, match="allow_credentials"):
            create_app(config_path)

    def test_a_named_origin_with_credentials_starts(self, fixture_project: ProjectFactory) -> None:
        """Listing the origins is the safe way to allow credentialed calls."""
        config_path = fixture_project(
            rest={
                "cors": {
                    "allow_origins": ["https://app.example.com"],
                    "allow_credentials": True,
                }
            },
        )
        assert create_app(config_path) is not None
