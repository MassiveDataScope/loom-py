"""What ``create_app`` refuses to build, and what it warns about.

The application factory is the last place where an unsafe shape can still be
turned into a startup error rather than a production incident: an exclusion
that opens a business route, a schema published anonymously, or a CORS policy
that hands credentials to every origin.
"""

from __future__ import annotations

import re
import warnings
from collections.abc import Callable
from typing import Any

import pytest
from fastapi.testclient import TestClient

from loom.core.config.errors import ConfigError
from loom.http.fastapi.app import create_app
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.helpers.openapi import AppSurface
from tests.unit.http.doubles import JwtSection

_OPENAPI = "/openapi.json"


class TestStartupExclusions:
    def test_a_catch_all_route_capturing_an_exclusion_aborts_startup(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """``GET /{tenant}`` serves ``/openapi.json``: the exclusion opens a business route."""
        config_path = fixture_project(
            rest={"auth": {"jwt": jwt_section()}}, prefix="/", route_path="/{tenant}"
        )
        with pytest.raises(ConfigError, match="business route"):
            create_app(config_path)

    def test_a_prefixed_interface_leaves_the_exclusions_alone(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """The ordinary shape — routes under a prefix — captures nothing."""
        config_path = fixture_project(rest={"auth": {"jwt": jwt_section()}})
        with pytest.warns(UserWarning):
            app = create_app(config_path)
        assert "/ping/" in AppSurface(app).paths()

    def test_an_unauthenticated_app_has_nothing_to_exclude(
        self, fixture_project: ProjectFactory
    ) -> None:
        """Without authentication there is no exclusion list to get wrong."""
        config_path = fixture_project(prefix="/", route_path="/{tenant}")
        app = create_app(config_path)
        assert "/{tenant}" in AppSurface(app).paths()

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

    def test_withholding_the_schema_silences_the_warning(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """The warning must be actionable: following it removes it."""
        config_path = fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt_section()}},
        )
        with warnings.catch_warnings(record=True) as raised:
            warnings.simplefilter("always")
            create_app(config_path)

        assert not [w for w in raised if "schema" in str(w.message)]

    def test_moving_the_docs_moves_the_exclusion(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """Default exclusions follow the effective paths, not a hardcoded tuple."""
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

    @pytest.mark.parametrize("path", ["/docs", "/health"], ids=["docs", "health"])
    def test_an_identity_sql_endpoint_at_a_surface_path_aborts_startup(
        self,
        path: str,
        fixture_project: ProjectFactory,
        jwt_section: JwtSection,
        identity_sql_at: Callable[[str], dict[str, Any]],
    ) -> None:
        """A path a surface opens by default is refused to an SQL endpoint like a listed one."""
        config_path = fixture_project(
            sql=identity_sql_at(path), rest={"auth": {"jwt": jwt_section()}}
        )

        with pytest.raises(
            ConfigError,
            match=re.escape(
                f"SQL connection 'analytics': the endpoint path {path!r} is listed in the "
                "authentication 'exclude_paths'"
            ),
        ):
            create_app(config_path)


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
