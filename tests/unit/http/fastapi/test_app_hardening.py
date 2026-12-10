"""What ``create_app`` refuses to build, and what it warns about.

The application factory is the last place where an unsafe shape can still be
turned into a startup error rather than a production incident: a schema
published anonymously, or a CORS policy that hands credentials to every origin.
"""

from __future__ import annotations

import re
import warnings
from typing import Any

import pytest
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry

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
        with pytest.warns(UserWarning), TestClient(create_app(config_path)) as client:
            statuses = (client.get(_OPENAPI).status_code, client.get("/acme").status_code)

        assert statuses == (200, 401)

    @pytest.mark.parametrize(
        ("docs_public", "status"),
        [pytest.param(True, 200, id="public"), pytest.param(False, 401, id="private")],
    )
    def test_the_docs_public_setting_decides_whether_the_schema_needs_credentials(
        self,
        docs_public: bool,
        status: int,
        fixture_project: ProjectFactory,
        jwt_section: JwtSection,
    ) -> None:
        """``app.rest.docs_public`` opens or locks the schema, the pages and the OAuth2 redirect."""
        rest = {"docs_public": docs_public, "auth": {"jwt": jwt_section()}}
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            app = create_app(fixture_project(rest=rest))

        with TestClient(app) as client:
            statuses = {
                client.get(path).status_code
                for path in (_OPENAPI, "/docs", "/redoc", "/docs/oauth2-redirect")
            }

        assert statuses == {status}

    def test_every_locked_surface_refuses_with_the_same_bytes(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """REST, documentation, metrics and health share one 401: status, challenge and body."""
        config_path = fixture_project(
            rest={"docs_public": False, "health_public": False, "auth": {"jwt": jwt_section()}},
            observability={
                "log": {"enabled": False},
                "prometheus": {"enabled": True, "public": False},
            },
        )
        app = create_app(config_path, metrics_registry=CollectorRegistry())

        with TestClient(app) as client:
            refusals = {
                (reply.status_code, reply.headers["www-authenticate"], reply.content)
                for reply in (
                    client.get(path, headers={"x-request-id": "t-1"})
                    for path in ("/ping/", "/docs", "/metrics", "/health")
                )
            }

        assert refusals == {
            (
                401,
                "Bearer",
                b'{"detail":{"trace_id":"t-1","code":"unauthenticated",'
                b'"message":"Authentication required: missing or invalid credentials."}}',
            )
        }

    def test_the_openapi_url_can_be_switched_off(self, fixture_project: ProjectFactory) -> None:
        """An operator disabling the docs must also be able to withhold the schema."""
        config_path = fixture_project(
            rest=NO_DOCS,
        )
        app = create_app(config_path)
        assert _OPENAPI not in AppSurface(app).paths()

    def test_an_authenticated_app_warns_about_its_anonymous_schema(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """The schema maps every route and field: publishing it anonymously is a slip."""
        config_path = fixture_project(rest={"auth": {"jwt": jwt_section()}})
        with pytest.warns(
            UserWarning,
            match=re.escape(
                "Authentication is enabled but /openapi.json, /docs, /redoc are served without it"
            ),
        ):
            create_app(config_path)

    @pytest.mark.parametrize(
        "rest",
        [pytest.param(NO_DOCS, id="withheld"), pytest.param({"docs_public": False}, id="locked")],
    )
    def test_withholding_or_locking_the_schema_silences_the_warning(
        self, rest: dict[str, Any], fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """The warning must be actionable: following it removes it."""
        config_path = fixture_project(rest={**rest, "auth": {"jwt": jwt_section()}})
        with warnings.catch_warnings(record=True) as raised:
            warnings.simplefilter("always")
            create_app(config_path)

        assert not [w for w in raised if "schema" in str(w.message)]

    def test_the_warning_names_the_moved_documentation_path(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """The warning follows the effective paths, not a hardcoded tuple."""
        config_path = fixture_project(
            rest={**NO_DOCS, "docs_url": "/internal/docs", "auth": {"jwt": jwt_section()}},
        )
        with pytest.warns(UserWarning, match="/internal/docs"):
            create_app(config_path)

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
