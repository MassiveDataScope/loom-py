"""Config-driven auth gate tests for the SQL endpoint in ``create_app`` (spec §4/§7.11).

These tests drive :func:`loom.http.fastapi.app.create_app` over a fixture
project. ``create_app`` must not open any network connection: the ClickHouse
registry is only entered during the app lifespan, which these tests never start.

:class:`TestSqlExposureRefusals` builds and mounts a
:class:`~loom.http.fastapi.sql.exposure.SqlExposure` directly: the same
invariants must hold for a hand-written composition root, where no YAML gate
ever runs.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import msgspec
import pytest
from fastapi import FastAPI

from loom.core.config.errors import ConfigError
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig
from loom.core.stores.sql.service import NullSqlQueryService
from loom.http.auth.abc import Authenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.app import create_app
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.http.fastapi.sql.exposure import SqlExposure
from loom.testing import make
from tests.helpers.composition import ProjectFactory
from tests.helpers.openapi import AppSurface
from tests.helpers.sql import DEFAULT_ROLES, make_sql_config
from tests.unit.http.doubles import JwtSection
from tests.unit.http.fastapi.sql.doubles import (
    EXTERNAL_CONNECTION,
    EXTERNAL_SETTING,
    IDENTITY_ENDPOINT,
    IDENTITY_SETTING,
    NO_OBSERVABILITY,
    ROLE_BINDING,
    ROLELESS,
    SQL_PATH,
    RolelessMechanism,
    SqlApp,
    SqlSection,
)

_UNBOUND_REFUSAL = (
    "SQL connection 'analytics': 'allowed_roles' is not empty but no role is bound to the "
    "caller identity ({reason}). Without that binding any authenticated caller could pick "
    "any allowlisted role. Either configure a mechanism that provides roles (for JWT: "
    "'app.rest.auth.jwt.roles_claim'), or leave 'allowed_roles' empty and pin a single "
    "'default_role'."
)

_EXCLUDED_REFUSAL = (
    "SQL connection 'analytics': the endpoint path {path!r} is listed in the "
    "authentication 'exclude_paths', which would serve it without authentication. "
    "Remove it from the exclusion list."
)

_IDENTITY_CONFIG = make(
    SqlConfig,
    connections={
        "analytics": make(
            SqlConnectionConfig, allowed_roles=DEFAULT_ROLES, sql_endpoint=IDENTITY_ENDPOINT
        )
    },
)


class TestSqlEndpointMounting:
    @pytest.mark.parametrize(
        ("endpoint", "connection", "rest", "authenticator"),
        [
            pytest.param(EXTERNAL_SETTING, {}, {}, None, id="external"),
            pytest.param(IDENTITY_SETTING, {}, {"auth": {"custom": True}}, ROLE_BINDING, id="code"),
            pytest.param(
                IDENTITY_SETTING,
                {"allowed_roles": list(DEFAULT_ROLES)},
                {"auth": {"custom": True}},
                ROLE_BINDING,
                id="code-binding-the-allowlisted-roles",
            ),
        ],
    )
    def test_a_guarded_endpoint_is_mounted(
        self,
        endpoint: dict[str, Any],
        connection: dict[str, Any],
        rest: dict[str, Any],
        authenticator: Authenticator | None,
        fixture_project: ProjectFactory,
        sql_section: SqlSection,
    ) -> None:
        """``auth: external``, or any mechanism able to guard ``auth: identity``, mounts it."""
        config_path = fixture_project(sql=sql_section(endpoint, **connection), rest=rest)

        app = create_app(config_path, authenticator=authenticator)

        assert SQL_PATH in AppSurface(app).paths()

    def test_a_jwt_section_mounts_the_endpoint_behind_the_authentication_middleware(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection, sql_section: SqlSection
    ) -> None:
        """``auth: identity`` plus ``app.rest.auth.jwt`` serves the route behind authentication."""
        config_path = fixture_project(
            sql=sql_section(IDENTITY_SETTING), rest={"auth": {"jwt": jwt_section()}}
        )

        app = create_app(config_path)

        middleware = [entry.cls for entry in app.user_middleware]
        assert SQL_PATH in AppSurface(app).paths() and AuthenticationMiddleware in middleware

    def test_an_enabled_endpoint_without_auth_is_not_mounted(
        self, fixture_project: ProjectFactory, sql_section: SqlSection
    ) -> None:
        """``enabled: true`` without ``auth`` boots the app but mounts nothing (double opt-in)."""
        config_path = fixture_project(sql=sql_section({"enabled": True}))

        app = create_app(config_path)

        assert not AppSurface(app).paths_under("/sql")

    def test_without_sql_section_no_sql_routes_are_mounted(
        self, fixture_project: ProjectFactory
    ) -> None:
        """Absent ``sql:`` section means zero changes: the app boots with no /sql routes."""
        app = create_app(fixture_project())

        assert not AppSurface(app).paths_under("/sql")


class TestSqlEndpointAuthWarnings:
    @pytest.mark.parametrize(
        ("connection", "match"),
        [
            pytest.param({}, SQL_PATH, id="names-the-path"),
            pytest.param({}, "default_role", id="every-caller-shares-the-default-role"),
            pytest.param({"readonly": False}, "readonly", id="writable-connection"),
        ],
    )
    def test_an_external_endpoint_warns_at_startup(
        self,
        connection: dict[str, Any],
        match: str,
        fixture_project: ProjectFactory,
        sql_section: SqlSection,
    ) -> None:
        """Every mounted SQL endpoint states its exposure when the application starts."""
        config_path = fixture_project(sql=sql_section(EXTERNAL_SETTING, **connection))

        with pytest.warns(UserWarning, match=match):
            create_app(config_path)

    def test_multi_role_endpoint_warns_naming_the_claim_that_binds_the_roles(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection, sql_section: SqlSection
    ) -> None:
        """``allowed_roles`` is the ceiling; the warning names the claim the roles come from."""
        config_path = fixture_project(
            sql=sql_section(IDENTITY_SETTING, allowed_roles=list(DEFAULT_ROLES)),
            rest={"auth": {"jwt": jwt_section(roles_claim="loom_sql_roles")}},
        )

        with pytest.warns(UserWarning, match="loom_sql_roles"):
            create_app(config_path)


class TestSqlEndpointAuthStartupFailures:
    @pytest.mark.parametrize(
        "connection",
        [{}, {"allowed_roles": list(DEFAULT_ROLES)}],
        ids=["single-role", "multi-role"],
    )
    def test_an_identity_endpoint_without_any_mechanism_fails_at_startup(
        self, connection: dict[str, Any], fixture_project: ProjectFactory, sql_section: SqlSection
    ) -> None:
        """``auth: identity`` demands authentication; its absence is refused before the roles."""
        config_path = fixture_project(sql=sql_section(IDENTITY_SETTING, **connection))

        with pytest.raises(ConfigError, match="the application configures no authentication"):
            create_app(config_path)

    def test_two_authentication_mechanisms_at_once_fail_at_startup(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection, sql_section: SqlSection
    ) -> None:
        """Two mechanisms mean two sources of truth for the caller: refuse to boot."""
        config_path = fixture_project(
            sql=sql_section(IDENTITY_SETTING),
            rest={"auth": {"jwt": jwt_section(), "custom": True}},
        )

        with pytest.raises(ConfigError, match="Exactly one authentication mechanism"):
            create_app(config_path, authenticator=ROLE_BINDING)

    @pytest.mark.parametrize(
        ("endpoint", "jwt", "match"),
        [
            pytest.param(
                IDENTITY_SETTING,
                {"audience": None},
                re.escape(
                    "SQL connection 'analytics': the endpoint requires a verified caller but "
                    "'app.rest.auth.jwt.audience' is not set."
                ),
                id="no-audience",
            ),
            pytest.param(
                IDENTITY_SETTING,
                {"exclude_paths": ["/docs", SQL_PATH]},
                re.escape(_EXCLUDED_REFUSAL.format(path=SQL_PATH)),
                id="default-path-excluded",
            ),
            pytest.param(
                {**IDENTITY_SETTING, "path": "/query/analytics"},
                {"exclude_paths": ["/query/analytics"]},
                re.escape(_EXCLUDED_REFUSAL.format(path="/query/analytics")),
                id="custom-path-excluded",
            ),
            pytest.param(
                {**IDENTITY_SETTING, "path": "/docs"},
                {},
                re.escape(_EXCLUDED_REFUSAL.format(path="/docs")),
                id="documentation-path-opened-by-default",
            ),
            pytest.param(
                {**IDENTITY_SETTING, "path": "/health"},
                {},
                re.escape(_EXCLUDED_REFUSAL.format(path="/health")),
                id="health-path-opened-by-default",
            ),
        ],
    )
    def test_a_jwt_that_cannot_guard_the_endpoint_fails_at_startup(
        self,
        endpoint: dict[str, Any],
        jwt: dict[str, Any],
        match: str,
        fixture_project: ProjectFactory,
        jwt_section: JwtSection,
        sql_section: SqlSection,
    ) -> None:
        """Tokens for other services, or a path served anonymously, void the identity binding."""
        config_path = fixture_project(
            sql=sql_section(endpoint), rest={"auth": {"jwt": jwt_section(**jwt)}}
        )

        with pytest.raises(ConfigError, match=f"^{match}"):
            create_app(config_path)

    def test_an_external_endpoint_on_an_excluded_literal_path_fails_at_startup(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection, sql_section: SqlSection
    ) -> None:
        """A second route on an excluded path would be served without credentials too."""
        config_path = fixture_project(
            sql=sql_section({**EXTERNAL_SETTING, "path": "/docs"}),
            rest={"auth": {"jwt": jwt_section()}},
        )

        with pytest.raises(
            ConfigError,
            match="^"
            + re.escape(
                "Authentication excludes '/docs', but 2 routes declare that path: "
                "'swagger_ui_html' (GET, HEAD), 'execute_sql_analytics' (POST): the exclusion "
                "would answer every one of them without any credentials. Remove it from "
                "'exclude_paths', or declare the other routes under another path."
            )
            + "$",
        ):
            create_app(config_path)


class TestUnboundMultiRoleRefusal:
    def test_create_app_refuses_with_the_one_template(
        self,
        fixture_project: ProjectFactory,
        roleless_mechanism: RolelessMechanism,
        sql_section: SqlSection,
    ) -> None:
        """A mechanism that binds no role cannot guard a multi-role endpoint at startup."""
        config_path = fixture_project(
            sql=sql_section(IDENTITY_SETTING, allowed_roles=list(DEFAULT_ROLES)),
            rest={"auth": roleless_mechanism.rest_auth},
        )

        with pytest.raises(ConfigError) as refused:
            create_app(config_path, authenticator=roleless_mechanism.authenticator)

        assert str(refused.value) == _UNBOUND_REFUSAL.format(reason=roleless_mechanism.reason)


class TestSqlExposureRefusals:
    def test_building_an_identity_endpoint_without_authentication_is_refused(self) -> None:
        """Every exposure is guarded at construction, a hand-built one included."""
        with pytest.raises(ConfigError) as refused:
            SqlExposure(_IDENTITY_CONFIG, ResolvedAuth.unauthenticated())

        assert str(refused.value) == (
            "SQL connection 'analytics': the endpoint requires a verified caller but the "
            "application configures no authentication. Add the 'app.rest.auth.jwt' section "
            "or pass create_app(authenticator=...)."
        )

    def test_building_an_unbound_multi_role_endpoint_is_refused_with_the_one_template(
        self, sql_app: SqlApp
    ) -> None:
        """Any composition root, not only create_app, meets the same refusal."""
        with pytest.raises(ConfigError) as refused:
            sql_app(_IDENTITY_CONFIG, authenticator=ROLELESS)

        assert str(refused.value) == _UNBOUND_REFUSAL.format(
            reason="the 'accepting' authentication mechanism provides none"
        )

    def test_mount_refuses_an_identity_endpoint_whose_path_is_excluded(
        self, sql_app: SqlApp
    ) -> None:
        """The exclusions are read when the endpoint is mounted, in every composition root."""
        with pytest.raises(ConfigError) as refused:
            sql_app(_IDENTITY_CONFIG, authenticator=ROLE_BINDING, excluded=(SQL_PATH,))

        assert str(refused.value) == _EXCLUDED_REFUSAL.format(path=SQL_PATH)

    def test_mount_after_the_exclusions_were_verified_is_refused(self) -> None:
        """A route added once ``verify`` ran would never be checked against the exclusions."""
        auth = ResolvedAuth.unauthenticated()
        app = FastAPI()
        auth.exclusions.verify(app)
        exposure = SqlExposure(make_sql_config(analytics=EXTERNAL_CONNECTION), auth)

        with pytest.raises(ConfigError) as refused:
            exposure.mount_on(app, NullSqlQueryService(), NO_OBSERVABILITY)

        assert str(refused.value) == (
            "Authentication exclusions are closed once verified: SQL endpoints mounted now "
            "would not be checked against them."
        )


class TestSqlStartupWarningLocation:
    def test_a_direct_mount_warns_at_its_caller(self, sql_app: SqlApp) -> None:
        """A hand composition is pointed at its own ``mount_on`` call (the fixture here)."""
        writable = msgspec.structs.replace(EXTERNAL_CONNECTION, readonly=False)

        with pytest.warns(UserWarning, match=SQL_PATH) as warned:
            sql_app(make_sql_config(analytics=writable))

        assert [Path(warning.filename).name for warning in warned] == ["conftest.py"] * 2

    def test_create_app_warns_at_the_runtime_mount(
        self, fixture_project: ProjectFactory, sql_section: SqlSection
    ) -> None:
        """``create_app`` is pointed at the composition root mounting SQL; its notice comes last."""
        config_path = fixture_project(sql=sql_section(EXTERNAL_SETTING))

        with pytest.warns(UserWarning, match=SQL_PATH) as warned:
            create_app(config_path)

        notice = warned[-1]
        assert (Path(notice.filename).parts[-2:], str(notice.message).partition(" (")[0]) == (
            ("fastapi", "runtime.py"),
            f"SQL endpoint mounted at {SQL_PATH}",
        )
