"""Parsing and fail-fast validation tests for the ``sql:`` section (spec §3/§7.1)."""

from __future__ import annotations

from typing import Any, Literal

import pytest

from loom.core.config import ConfigContext, ConfigSection
from loom.core.config.errors import ConfigError
from loom.core.stores.sql.config import SqlConfig, SqlEndpointConfig
from tests.unit.core.sql._fakes import make_connection_config, make_sql_config


def _minimal(**overrides: Any) -> dict[str, Any]:
    """Minimal valid connection per the spec (backend + url)."""
    base: dict[str, Any] = {"backend": "clickhouse", "url": "http://localhost:8123"}
    base.update(overrides)
    return base


def _parse(connection: dict[str, Any]) -> SqlConfig:
    """Parse a single 'analytics' connection via ConfigContext + ConfigSection.SQL."""
    ctx = ConfigContext.from_dict({"sql": {"connections": {"analytics": connection}}})
    return ctx.section(ConfigSection.SQL, SqlConfig)


class TestSqlConfig:
    def test_config_key_sql_points_at_the_sql_section(self) -> None:
        """``ConfigSection.SQL`` exists and resolves to the 'sql' YAML path."""
        assert str(ConfigSection.SQL) == "sql"

    def test_parses_defaults_when_connection_is_minimal(self) -> None:
        """A connection with only backend+url adopts every default from spec §3."""
        conn = _parse(_minimal()).connections["analytics"]
        assert (
            conn.readonly,
            conn.default_limit,
            conn.max_limit,
            conn.max_execution_time,
            conn.max_sql_bytes,
            conn.connect_timeout,
            conn.read_timeout,
            conn.executor_threads,
            conn.pool.size,
        ) == (True, 1000, 10000, 30, 262144, 10, 60, None, None)

    def test_endpoint_is_disabled_when_not_declared(self) -> None:
        """``sql_endpoint.enabled`` is opt-in: default False (double opt-in of §4)."""
        conn = _parse(_minimal()).connections["analytics"]
        assert conn.sql_endpoint.enabled is False

    def test_extra_settings_are_empty_when_not_declared(self) -> None:
        """``settings:`` defaults to an empty mapping (no implicit CH settings)."""
        conn = _parse(_minimal()).connections["analytics"]
        assert dict(conn.settings) == {}

    def test_parses_allowed_roles_and_default_role_when_declared(self) -> None:
        """The allowlist and default_role from YAML arrive typed in the config."""
        conn = _parse(
            _minimal(
                allowed_roles=["role_viz_reader", "role_viz_sales"],
                default_role="role_viz_reader",
            )
        ).connections["analytics"]
        assert (tuple(conn.allowed_roles), conn.default_role) == (
            ("role_viz_reader", "role_viz_sales"),
            "role_viz_reader",
        )

    def test_parses_multiple_connections_when_more_than_one(self) -> None:
        """Every entry under ``connections`` yields its own named connection."""
        ctx = ConfigContext.from_dict(
            {"sql": {"connections": {"analytics": _minimal(), "reporting": _minimal()}}}
        )
        config = ctx.section(ConfigSection.SQL, SqlConfig)
        assert set(config.connections) == {"analytics", "reporting"}

    def test_fails_when_url_is_missing(self) -> None:
        """``url`` is mandatory: its absence aborts the parse with ConfigError."""
        with pytest.raises(ConfigError):
            _parse({"backend": "clickhouse"})

    def test_fails_when_an_allowlist_role_has_invalid_format(self) -> None:
        """Roles outside ``^[A-Za-z0-9_]+$`` are rejected fail-fast (anti-injection)."""
        connection = _minimal(allowed_roles=["role-bad!"])
        with pytest.raises(ConfigError):
            _parse(connection)

    def test_fails_when_an_allowlist_role_has_unicode_word_characters(self) -> None:
        """Role validation is ASCII-only: Unicode word characters are rejected."""
        connection = _minimal(allowed_roles=["señor"])
        with pytest.raises(ConfigError):
            _parse(connection)

    def test_fails_when_default_role_has_invalid_format(self) -> None:
        """``default_role`` follows the same format validation as the allowlist."""
        connection = _minimal(default_role="bad role;drop")
        with pytest.raises(ConfigError):
            _parse(connection)

    def test_fails_when_backend_is_unknown(self) -> None:
        """Only ``clickhouse`` is supported: any other backend => ConfigError."""
        connection = _minimal(backend="postgres")
        with pytest.raises(ConfigError):
            _parse(connection)

    def test_fails_when_default_limit_exceeds_max_limit(self) -> None:
        """``default_limit <= max_limit`` is validated at parse time, not at runtime."""
        connection = _minimal(default_limit=100, max_limit=10)
        with pytest.raises(ConfigError):
            _parse(connection)

    def test_fails_when_endpoint_enabled_without_default_role_or_allowlist(self) -> None:
        """``enabled: true`` without any role cannot mount an endpoint (fail-closed)."""
        connection = _minimal(sql_endpoint={"enabled": True, "auth": "external"})
        with pytest.raises(ConfigError):
            _parse(connection)

    def test_repr_redacts_the_dsn_credentials(self) -> None:
        """``repr`` never exposes the DSN password (docs promise redaction)."""
        conn = _parse(
            _minimal(url="clickhouse://loom_user:s3cr3t_pw@ch.internal:8123/analytics")
        ).connections["analytics"]
        rendered = repr(conn)
        assert ("s3cr3t_pw" in rendered, "://loom_user:***@ch.internal" in rendered) == (
            False,
            True,
        )

    def test_credentials_default_to_none_when_not_declared(self) -> None:
        """Without explicit credentials the driver keeps whatever the DSN carries."""
        conn = _parse(_minimal()).connections["analytics"]
        assert (conn.username, conn.password) == (None, None)

    def test_parses_explicit_credentials_when_declared(self) -> None:
        """``username``/``password`` arrive typed, whatever characters they carry."""
        conn = _parse(_minimal(username="mcp_reader", password="p4ss#with%23hash")).connections[
            "analytics"
        ]
        assert (conn.username, conn.password) == ("mcp_reader", "p4ss#with%23hash")

    def test_repr_never_exposes_the_explicit_password(self) -> None:
        """The ``repr`` masks the credential fields."""
        conn = _parse(_minimal(username="mcp_reader", password="s3cr3t_pw")).connections[
            "analytics"
        ]
        assert "s3cr3t_pw" not in repr(conn)

    def test_repr_masks_the_backend_settings(self) -> None:
        """``settings`` may carry a credential; the repr keeps the key and masks the value."""
        conn = _parse(_minimal(settings={"http_password": "s3cr3t_pw"})).connections["analytics"]
        rendered = repr(conn)
        assert ("s3cr3t_pw" in rendered, "'http_password': '***'" in rendered) == (False, True)

    def test_fails_when_auth_has_an_unknown_value(self) -> None:
        """``auth`` only admits 'identity' or 'external'; any other value => ConfigError."""
        connection = _minimal(
            allowed_roles=["role_viz_reader"],
            default_role="role_viz_reader",
            sql_endpoint={"enabled": True, "auth": "basic"},
        )
        with pytest.raises(ConfigError):
            _parse(connection)

    def test_refuses_the_removed_jwt_auth_mode_naming_the_field(self) -> None:
        """``auth: jwt`` is refused at decode and the error names the field."""
        connection = _minimal(
            default_role="role_viz_reader",
            sql_endpoint={"enabled": True, "auth": "jwt"},
        )
        with pytest.raises(ConfigError, match=r"'jwt'.*sql_endpoint\.auth"):
            _parse(connection)

    def test_parses_an_endpoint_with_an_allowlist_under_identity_bound_auth(self) -> None:
        """An allowlist is representable under the auth mode that carries an identity."""
        conn = _parse(
            _minimal(
                allowed_roles=["role_viz_reader"],
                sql_endpoint={"enabled": True, "auth": "identity"},
            )
        ).connections["analytics"]
        assert (conn.sql_endpoint.enabled, conn.sql_endpoint.auth) == (True, "identity")

    def test_allows_an_enabled_endpoint_with_an_empty_allowlist_and_default_role(self) -> None:
        """The single-role shape stays valid: no allowlist means no role to escalate to."""
        conn = _parse(
            _minimal(
                allowed_roles=[],
                default_role="role_viz_reader",
                sql_endpoint={"enabled": True, "auth": "external"},
            )
        ).connections["analytics"]
        assert (conn.sql_endpoint.enabled, conn.sql_endpoint.auth) == (True, "external")

    def test_fails_when_an_allowlisted_endpoint_uses_external_auth(self) -> None:
        """External auth exposes no verified identity, so it can never bind roles."""
        connection = _minimal(
            allowed_roles=["role_viz_reader", "role_viz_sales"],
            default_role="role_viz_reader",
            sql_endpoint={"enabled": True, "auth": "external"},
        )
        with pytest.raises(ConfigError, match="allowed_roles"):
            _parse(connection)

    def test_fails_when_an_allowlisted_endpoint_declares_no_auth(self) -> None:
        """Without an auth mode there is no identity to bind the allowlist to."""
        connection = _minimal(
            allowed_roles=["role_viz_reader"],
            default_role="role_viz_reader",
            sql_endpoint={"enabled": True},
        )
        with pytest.raises(ConfigError, match="allowed_roles"):
            _parse(connection)

    def test_endpoint_config_does_not_expose_a_roles_claim_field(self) -> None:
        """The claim name belongs to the auth mechanism, not to the ``sql:`` section."""
        assert "roles_claim" not in SqlEndpointConfig.__struct_fields__


class TestSqlConnectionRules:
    @pytest.mark.parametrize(
        ("allowed_roles", "expected"),
        [(("role_a", "role_b"), "jwt"), ((), None)],
        ids=["multi_role_keeps_the_mechanism", "single_role_binds_nothing"],
    )
    def test_bound_mechanism_narrows_to_the_connection(
        self, allowed_roles: tuple[str, ...], expected: str | None
    ) -> None:
        """Only a connection with an allowlist binds roles to the identity."""
        connection = make_connection_config(allowed_roles=allowed_roles)

        assert connection.bound_mechanism("jwt") == expected

    @pytest.mark.parametrize(
        ("roles", "default_role", "expected"),
        [
            (("role_a", "role_b"), "role_viz_reader", "role_a,role_b"),
            ((), "role_viz_reader", "role_viz_reader"),
            ((), None, ""),
        ],
        ids=["resolved_roles", "default_role", "no_role_at_all"],
    )
    def test_effective_roles_label_names_the_roles_that_run(
        self, roles: tuple[str, ...], default_role: str | None, expected: str
    ) -> None:
        """An empty resolution runs as ``default_role``, so the label says so."""
        connection = make_connection_config(default_role=default_role)

        assert connection.effective_roles_label(roles) == expected

    @pytest.mark.parametrize(
        ("sql", "expected"),
        [("abcd", True), ("abcde", False), ("ñññ", False)],
        ids=["at_the_bound", "one_byte_over", "multibyte_counts_bytes"],
    )
    def test_admits_statement_measures_utf8_bytes(self, sql: str, expected: bool) -> None:
        """``max_sql_bytes`` bounds the encoded statement, not its characters."""
        connection = make_connection_config(max_sql_bytes=4)

        assert connection.admits_statement(sql) is expected


class TestMountedEndpoints:
    @pytest.mark.parametrize(
        ("enabled", "auth", "expected"),
        [
            (True, "identity", True),
            (True, "external", True),
            (True, None, False),
            (False, "identity", False),
        ],
        ids=["identity", "external", "enabled_without_auth", "auth_without_enabled"],
    )
    def test_is_mounted_needs_both_opt_ins(
        self, enabled: bool, auth: Literal["identity", "external"] | None, expected: bool
    ) -> None:
        """An endpoint is served only when enabled and with an explicit ``auth``."""
        endpoint = SqlEndpointConfig(enabled=enabled, auth=auth)

        assert endpoint.is_mounted is expected

    def test_mounted_endpoints_names_only_the_mounted_connections(self) -> None:
        """Connections without a mounted endpoint are left out."""
        config = make_sql_config(
            served=make_connection_config(
                allowed_roles=(), sql_endpoint=SqlEndpointConfig(enabled=True, auth="external")
            ),
            hidden=make_connection_config(),
        )

        assert config.mounted_endpoints() == ("served",)
