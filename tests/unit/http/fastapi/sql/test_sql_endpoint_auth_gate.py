"""Config-driven auth gate tests for the SQL endpoint in ``create_app`` (spec §4/§7.11).

These tests drive :func:`loom.http.fastapi.app.create_app` with temporary YAML
configs plus a minimal discoverable app package, mirroring the structure used by
``tests/integration/celery_bootstrap``. ``create_app`` must not open any network
connection: the ClickHouse registry is only entered during the app lifespan,
which these tests never start.

The last test drives :func:`loom.http.fastapi.sql.endpoints.mount_sql_endpoints` directly:
the same invariant must hold for a hand-written composition root, where no YAML
gate ever runs.
"""

from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI

from loom.core.config.errors import ConfigError
from loom.core.identity import Identity
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig, SqlEndpointConfig
from loom.core.stores.sql.service import NullSqlQueryService
from loom.http.auth.abc import Authenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.app import create_app
from loom.http.fastapi.sql.endpoints import mount_sql_endpoints
from loom.testing import make
from tests.helpers.authenticators import AcceptingAuthenticator
from tests.helpers.composition import ProjectFactory
from tests.unit.http.doubles import JwtSection, SecretFile
from tests.unit.http.fastapi.doubles import route_paths

_CALLER = make(Identity, subject="stub-user")
_ROLE_BINDING = AcceptingAuthenticator(_CALLER)
_ROLELESS = AcceptingAuthenticator(_CALLER, provides_roles=False)


def _sql_section(endpoint: dict[str, Any], **conn_overrides: Any) -> dict[str, Any]:
    """SQL section with a single 'analytics' connection and the given endpoint.

    The default connection is the single-role shape (empty allowlist plus a
    fixed ``default_role``): an allowlist is only representable on a mounted
    endpoint under ``sql_endpoint.auth: identity`` (spec §4).
    """
    connection: dict[str, Any] = {
        "backend": "clickhouse",
        "url": "http://localhost:8123",
        "allowed_roles": [],
        "default_role": "role_viz_reader",
        "sql_endpoint": endpoint,
    }
    connection.update(conn_overrides)
    return {"connections": {"analytics": connection}}


_UNBOUND_REFUSAL = (
    "SQL connection 'analytics': 'allowed_roles' is not empty but no role is bound to the "
    "caller identity ({reason}). Without that binding any authenticated caller could pick "
    "any allowlisted role. Either configure a mechanism that provides roles (for JWT: "
    "'app.rest.auth.jwt.roles_claim'), or leave 'allowed_roles' empty and pin a single "
    "'default_role'."
)


class TestSqlEndpointMountsOnlyWithAnIdentityMechanism:
    def test_auth_identity_without_any_mechanism_fails_at_startup(
        self, fixture_project: ProjectFactory
    ) -> None:
        """``auth: identity`` demands an authentication mechanism: its absence aborts."""
        config_path = fixture_project(sql=_sql_section({"enabled": True, "auth": "identity"}))
        with pytest.raises(ConfigError, match="authentication"):
            create_app(config_path)

    def test_auth_external_mounts_the_endpoint(self, fixture_project: ProjectFactory) -> None:
        """``auth: external`` mounts the route (operator acknowledges external auth)."""
        config_path = fixture_project(sql=_sql_section({"enabled": True, "auth": "external"}))
        app = create_app(config_path)
        assert "/sql/analytics" in route_paths(app)

    def test_enabled_endpoint_without_auth_field_does_not_mount(
        self, fixture_project: ProjectFactory
    ) -> None:
        """``enabled: true`` without ``auth`` boots the app but mounts nothing."""
        config_path = fixture_project(sql=_sql_section({"enabled": True}))
        app = create_app(config_path)
        assert not any(path.startswith("/sql") for path in route_paths(app))

    def test_auth_identity_with_a_jwt_section_mounts_the_endpoint(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """``auth: identity`` plus a configured mechanism mounts the route."""
        config_path = fixture_project(
            sql=_sql_section({"enabled": True, "auth": "identity"}),
            rest={"auth": {"jwt": jwt_section()}},
        )
        app = create_app(config_path)
        assert "/sql/analytics" in route_paths(app)

    def test_a_configured_mechanism_mounts_the_authentication_middleware(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """A present ``app.rest.auth.jwt`` section wires authentication into the app."""
        config_path = fixture_project(
            sql=_sql_section({"enabled": True, "auth": "identity"}),
            rest={"auth": {"jwt": jwt_section()}},
        )
        app = create_app(config_path)
        assert any(m.cls is AuthenticationMiddleware for m in app.user_middleware)

    def test_two_authentication_mechanisms_at_once_fail_at_startup(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """Two mechanisms mean two sources of truth for the caller: refuse to boot."""
        config_path = fixture_project(
            sql=_sql_section({"enabled": True, "auth": "identity"}),
            rest={"auth": {"jwt": jwt_section(), "custom": True}},
        )
        authenticator = _ROLE_BINDING
        with pytest.raises(ConfigError, match="Exactly one authentication mechanism"):
            create_app(config_path, authenticator=authenticator)

    def test_without_sql_section_no_sql_routes_are_mounted(
        self, fixture_project: ProjectFactory
    ) -> None:
        """Absent ``sql:`` section means zero changes: the app boots with no /sql routes."""
        config_path = fixture_project()
        app = create_app(config_path)
        assert not any(path.startswith("/sql") for path in route_paths(app))


class TestSqlEndpointAuthWarnings:
    def test_auth_external_warns_at_startup(self, fixture_project: ProjectFactory) -> None:
        """Every mounted SQL endpoint emits a startup warning naming its path."""
        config_path = fixture_project(sql=_sql_section({"enabled": True, "auth": "external"}))
        with pytest.warns(UserWarning, match="/sql/analytics"):
            create_app(config_path)

    def test_multi_role_endpoint_warns_naming_the_claim_that_binds_the_roles(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """The startup warning must name the verified claim the roles are bound to.

        ``allowed_roles`` is the ceiling of the connection; the effective roles come
        from the claim, so the warning states both (threat model in
        ``docs/rest/sql.md``).
        """
        config_path = fixture_project(
            sql=_sql_section(
                {"enabled": True, "auth": "identity"},
                allowed_roles=["role_viz_reader", "role_viz_sales"],
            ),
            rest={"auth": {"jwt": jwt_section(roles_claim="loom_sql_roles")}},
        )
        with pytest.warns(UserWarning, match="loom_sql_roles"):
            create_app(config_path)

    def test_single_role_endpoint_warns_that_every_caller_shares_the_default_role(
        self, fixture_project: ProjectFactory
    ) -> None:
        """Without an allowlist there is no per-caller distinction: say so explicitly."""
        config_path = fixture_project(sql=_sql_section({"enabled": True, "auth": "external"}))
        with pytest.warns(UserWarning, match="default_role"):
            create_app(config_path)

    def test_non_readonly_enabled_endpoint_warns_at_startup(
        self, fixture_project: ProjectFactory
    ) -> None:
        """``readonly: false`` plus an enabled endpoint triggers a startup warning."""
        config_path = fixture_project(
            sql=_sql_section({"enabled": True, "auth": "external"}, readonly=False)
        )
        with pytest.warns(UserWarning, match="readonly"):
            create_app(config_path)


class TestSqlEndpointAuthStartupFailures:
    def test_multi_role_endpoint_without_any_mechanism_fails_on_the_missing_authentication(
        self, fixture_project: ProjectFactory
    ) -> None:
        """With no mechanism at all, startup refuses the missing authentication first."""
        config_path = fixture_project(
            sql=_sql_section(
                {"enabled": True, "auth": "identity"},
                allowed_roles=["role_viz_reader", "role_viz_sales"],
            )
        )

        with pytest.raises(ConfigError, match="the application configures no authentication"):
            create_app(config_path)

    def test_auth_jwt_without_audience_fails_at_startup(
        self, fixture_project: ProjectFactory, secret_file: SecretFile
    ) -> None:
        """Binding roles to a claim is void if tokens minted for other services pass."""
        config_path = fixture_project(
            sql=_sql_section({"enabled": True, "auth": "identity"}),
            rest={"auth": {"jwt": {"secret_path": secret_file(), "algorithms": ["HS256"]}}},
        )
        with pytest.raises(ConfigError, match="audience"):
            create_app(config_path)

    def test_sql_path_excluded_from_jwt_authentication_fails_at_startup(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """A mounted SQL path listed in ``exclude_paths`` would bypass authentication."""
        config_path = fixture_project(
            sql=_sql_section({"enabled": True, "auth": "identity"}),
            rest={"auth": {"jwt": jwt_section(exclude_paths=["/docs", "/sql/analytics"])}},
        )
        with pytest.raises(ConfigError, match="exclude_paths"):
            create_app(config_path)

    def test_custom_sql_path_excluded_from_jwt_authentication_fails_at_startup(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """The check follows the configured ``path``, not only the default one."""
        config_path = fixture_project(
            sql=_sql_section({"enabled": True, "auth": "identity", "path": "/query/analytics"}),
            rest={"auth": {"jwt": jwt_section(exclude_paths=["/query/analytics"])}},
        )
        with pytest.raises(ConfigError, match="exclude_paths"):
            create_app(config_path)


class TestCustomAuthenticatorSatisfiesTheGate:
    def test_a_custom_authenticator_satisfies_the_identity_gate(
        self, fixture_project: ProjectFactory
    ) -> None:
        """Agnosticism at the composition root: any mechanism unlocks the endpoint."""
        config_path = fixture_project(
            sql=_sql_section({"enabled": True, "auth": "identity"}), rest={"auth": {"custom": True}}
        )
        app = create_app(config_path, authenticator=_ROLE_BINDING)
        assert "/sql/analytics" in route_paths(app)

    def test_a_custom_authenticator_binds_the_allowlisted_roles(
        self, fixture_project: ProjectFactory
    ) -> None:
        """A mechanism declaring ``provides_roles`` unlocks a multi-role endpoint."""
        config_path = fixture_project(
            sql=_sql_section(
                {"enabled": True, "auth": "identity"},
                allowed_roles=["role_viz_reader", "role_viz_sales"],
            ),
            rest={"auth": {"custom": True}},
        )
        app = create_app(config_path, authenticator=_ROLE_BINDING)
        assert "/sql/analytics" in route_paths(app)


class TestUnboundMultiRoleRefusal:
    def test_create_app_refuses_a_jwt_without_roles_claim_with_the_one_template(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """A mechanism that binds no role cannot guard a multi-role endpoint at startup."""
        config_path = fixture_project(
            sql=_sql_section(
                {"enabled": True, "auth": "identity"},
                allowed_roles=["role_viz_reader", "role_viz_sales"],
            ),
            rest={"auth": {"jwt": jwt_section()}},
        )

        with pytest.raises(ConfigError) as refused:
            create_app(config_path)

        assert str(refused.value) == _UNBOUND_REFUSAL.format(
            reason="the 'jwt' authentication mechanism provides none"
        )

    def test_create_app_refuses_a_custom_mechanism_without_roles_with_the_one_template(
        self, fixture_project: ProjectFactory
    ) -> None:
        """The same refusal holds for a mechanism supplied in code."""
        config_path = fixture_project(
            sql=_sql_section(
                {"enabled": True, "auth": "identity"},
                allowed_roles=["role_viz_reader", "role_viz_sales"],
            ),
            rest={"auth": {"custom": True}},
        )

        with pytest.raises(ConfigError) as refused:
            create_app(config_path, authenticator=_ROLELESS)

        assert str(refused.value) == _UNBOUND_REFUSAL.format(
            reason="the 'accepting' authentication mechanism provides none"
        )

    @pytest.mark.parametrize(
        ("authenticator", "reason"),
        [
            (None, "no authentication mechanism is configured"),
            (_ROLELESS, "the 'accepting' authentication mechanism provides none"),
        ],
        ids=["no_mechanism", "mechanism_without_roles"],
    )
    def test_mount_refuses_with_the_one_template(
        self, authenticator: Authenticator | None, reason: str
    ) -> None:
        """Any composition root, not only create_app, meets the same refusal."""
        config = make(
            SqlConfig,
            connections={
                "analytics": make(
                    SqlConnectionConfig,
                    allowed_roles=("role_a", "role_b"),
                    sql_endpoint=make(SqlEndpointConfig, enabled=True, auth="identity"),
                )
            },
        )

        with pytest.raises(ConfigError) as refused:
            mount_sql_endpoints(
                FastAPI(),
                service=NullSqlQueryService(),
                config=config,
                authenticator=authenticator,
            )

        assert str(refused.value) == _UNBOUND_REFUSAL.format(reason=reason)
