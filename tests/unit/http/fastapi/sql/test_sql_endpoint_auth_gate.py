"""Config-driven auth gate tests for the SQL endpoint (spec §4/§7.11).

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

from loom.composition import Project
from loom.core.config.errors import ConfigError
from loom.core.di.container import LoomContainer
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig
from loom.http.auth.abc import Authenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.app import create_app
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.http.fastapi.runtime import FastAPIRuntime, RestDeclaration
from loom.http.fastapi.sql.exposure import SqlExposure
from loom.serverless.aws.lambda_.interfaces import HttpFunction
from loom.testing import make
from tests.helpers.auth_installer import AuthInstaller
from tests.helpers.composition import ProjectFactory
from tests.helpers.openapi import AppSurface
from tests.helpers.sql import DEFAULT_ROLES, make_sql_config
from tests.unit.http.doubles import JwtSection
from tests.unit.http.fastapi.sql.doubles import (
    EXTERNAL_CONNECTION,
    EXTERNAL_SETTING,
    IDENTITY_ENDPOINT,
    IDENTITY_SETTING,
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
        auth_installer: AuthInstaller,
    ) -> None:
        """``auth: external``, or any mechanism able to guard ``auth: identity``, mounts it."""
        packages = (auth_installer.package(authenticator),) if authenticator is not None else ()
        path = fixture_project(
            sql=sql_section(endpoint, **connection), rest=rest, packages=packages
        )

        app = create_app(path)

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
        ("uses_jwt", "remediation"),
        [
            (
                False,
                "'lambda.functions.orders_api.trigger.auth' selects no authentication "
                "mechanism. Add the 'lambda.functions.orders_api.trigger.auth.jwt' section or set "
                "'lambda.functions.orders_api.trigger.auth.custom: true'",
            ),
            (True, "'lambda.functions.orders_api.trigger.auth.jwt.audience' is not set."),
        ],
        ids=["no-mechanism", "jwt-without-audience"],
    )
    def test_a_named_functions_verified_caller_refusal_names_its_own_auth(
        self,
        fixture_project: ProjectFactory,
        jwt_section: JwtSection,
        sql_section: SqlSection,
        uses_jwt: bool,
        remediation: str,
    ) -> None:
        jwt = jwt_section()
        trigger = {
            "source": "http",
            "interfaces": ["ConfigPingInterface"],
            "auth": {"jwt": {**jwt, "audience": None}} if uses_jwt else {},
        }
        path = fixture_project(
            sql=sql_section(IDENTITY_SETTING),
            rest={"auth": {"jwt": jwt}},
            sections={"lambda": {"functions": {"orders_api": {"trigger": trigger}}}},
        )
        project = Project.load(path)
        function = HttpFunction.from_config(project.config, "orders_api")
        _, declared = RestDeclaration.compose(
            project, auth_section=function.auth_section, select_interfaces=function.select
        )
        container = LoomContainer()
        container.seal()

        with pytest.raises(ConfigError, match=re.escape(remediation)):
            declared.resolve_auth(container)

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

        with pytest.raises(
            ConfigError, match="'app.rest.auth' selects no authentication mechanism"
        ):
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
            create_app(config_path)

    def test_a_jwt_without_an_audience_fails_at_startup(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection, sql_section: SqlSection
    ) -> None:
        """Tokens for other services void the identity binding."""
        config_path = fixture_project(
            sql=sql_section(IDENTITY_SETTING), rest={"auth": {"jwt": jwt_section(audience=None)}}
        )

        with pytest.raises(
            ConfigError,
            match="^"
            + re.escape(
                "SQL connection 'analytics': the endpoint requires a verified caller but "
                "'app.rest.auth.jwt.audience' is not set."
            ),
        ):
            create_app(config_path)


class TestUnboundMultiRoleRefusal:
    def test_compose_refuses_with_the_one_template(
        self,
        fixture_project: ProjectFactory,
        roleless_mechanism: RolelessMechanism,
        sql_section: SqlSection,
        auth_installer: AuthInstaller,
    ) -> None:
        """A mechanism that binds no role cannot guard a multi-role endpoint at startup."""
        authenticator = roleless_mechanism.authenticator
        packages = (auth_installer.package(authenticator),) if authenticator is not None else ()
        path = fixture_project(
            sql=sql_section(IDENTITY_SETTING, allowed_roles=list(DEFAULT_ROLES)),
            rest={"auth": roleless_mechanism.rest_auth},
            packages=packages,
        )
        with pytest.raises(ConfigError) as refused:
            Project.load(path).compose(FastAPIRuntime())

        assert str(refused.value) == _UNBOUND_REFUSAL.format(reason=roleless_mechanism.reason)


class TestSqlExposureRefusals:
    def test_building_an_identity_endpoint_without_authentication_is_refused(self) -> None:
        """Every exposure is guarded at construction, a hand-built one included."""
        with pytest.raises(ConfigError) as refused:
            SqlExposure(_IDENTITY_CONFIG, ResolvedAuth.unauthenticated())

        assert str(refused.value) == (
            "SQL connection 'analytics': the endpoint requires a verified caller but "
            "'app.rest.auth' selects no authentication mechanism. Add the 'app.rest.auth.jwt' "
            "section "
            "or set 'app.rest.auth.custom: true' and bind an Authenticator in an installer."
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
