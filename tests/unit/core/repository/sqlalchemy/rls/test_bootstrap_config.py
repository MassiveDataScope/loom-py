from __future__ import annotations

import base64
import dataclasses

import pytest

from loom.core.config import ConfigError
from loom.core.connections import AwsClientConfig
from loom.core.errors import InvalidValue
from loom.core.model.redaction import Dsn
from loom.core.stores.database import DatabaseConfig
from loom.stores.sqlalchemy.rls import (
    MIN_SERVER_VERSION_NUM,
    BootstrapConfig,
    DatabaseRoles,
    DatabaseUser,
    GuardBootstrap,
    SchemaBootstrap,
    SchemaNames,
)
from loom.stores.sqlalchemy.rls.administration import SchemaAdministration
from loom.stores.sqlalchemy.rls.bootstrap import CONFIGURE, SET_PASSWORD
from loom.stores.sqlalchemy.rls.config import Access
from loom.testing import make

SALT = b"0123456789abcdef"


def _config(**overrides: object) -> BootstrapConfig:
    config = BootstrapConfig(
        schema="s1",
        roles=DatabaseRoles(owner="r_owner", migrator="r_migrator"),
        database_users={
            "u_read": DatabaseUser(login=True, access="read"),
            "u_write": DatabaseUser(login=True, access="write"),
            "u_bypass": DatabaseUser(login=True, access="bypass"),
        },
        names=SchemaNames.derived("s1"),
    )
    return dataclasses.replace(config, **overrides)


def _names(**overrides: str) -> SchemaNames:
    return dataclasses.replace(SchemaNames.derived("s1"), **overrides)


class TestBootstrapConfig:
    def test_a_valid_config_validates_to_itself(self) -> None:
        config = _config()

        assert config.validated() is config

    @pytest.mark.parametrize("access", ["read_all", "write_all"])
    def test_a_guard_refuses_an_all_rows_access(self, access: Access) -> None:
        config = _config(database_users={"u_ops": DatabaseUser(login=True, access=access)})

        with pytest.raises(InvalidValue, match=r'database_users u_ops .*access: "bypass"'):
            config.validated()

    def test_bypass_users_keep_declaration_order(self) -> None:
        config = _config(
            database_users={
                "ops_b": DatabaseUser(login=True, access="bypass"),
                "u_write": DatabaseUser(login=True, access="write"),
                "ops_a": DatabaseUser(login=True, access="bypass"),
            }
        )

        assert config.bypass_users == ("ops_b", "ops_a")

    @pytest.mark.parametrize(
        "bad",
        [
            {"schema": "my-schema"},
            {"schema": "1st"},
            {"roles": DatabaseRoles(owner="own;er", migrator="r_migrator")},
            {"roles": DatabaseRoles(owner="r_owner", migrator="public")},
            {"database_users": {"drop table": DatabaseUser(login=True, access="read")}},
            {"names": _names(guard="Guard")},
            {"names": _names(readers="pg_readers")},
            {"names": _names(writers="s1-writers")},
            {"names": _names(version_table="select")},
            {"names": _names(data_version_table="1st")},
        ],
    )
    def test_bad_identifiers_are_rejected(self, bad: dict[str, object]) -> None:
        config = _config(**bad)

        with pytest.raises(ValueError, match="identifier"):
            config.validated()

    @pytest.mark.parametrize(
        ("field", "limit"),
        [("guard", 58), ("version_table", 59), ("data_version_table", 59), ("readers", 63)],
    )
    def test_names_longer_than_their_limit_are_rejected(self, field: str, limit: int) -> None:
        config = _config(names=_names(**{field: "n" * (limit + 1)}))

        with pytest.raises(ValueError, match=f"at most {limit}"):
            config.validated()

    @pytest.mark.parametrize(
        ("field", "limit"),
        [("guard", 58), ("version_table", 59), ("data_version_table", 59), ("readers", 63)],
    )
    def test_names_at_their_limit_are_accepted(self, field: str, limit: int) -> None:
        config = _config(names=_names(**{field: "n" * limit}))

        assert config.validated() is config

    def test_a_schema_longer_than_47_characters_is_rejected(self) -> None:
        config = _config(schema="s" * 48)

        with pytest.raises(ValueError, match="at most 47"):
            config.validated()

    @pytest.mark.parametrize(
        "bad",
        [
            {"roles": DatabaseRoles(owner="r_same", migrator="r_same")},
            {"names": _names(readers="s1_group", writers="s1_group")},
            {"names": _names(readers="r_owner")},
            {"names": _names(writers="r_migrator")},
            {"database_users": {"s1_readers": DatabaseUser(login=True, access="read")}},
            {"database_users": {"r_owner": DatabaseUser(login=True, access="write")}},
        ],
    )
    def test_roles_must_have_distinct_names(self, bad: dict[str, object]) -> None:
        config = _config(**bad)

        with pytest.raises(ValueError, match="distinct names"):
            config.validated()

    def test_the_two_version_tables_must_differ(self) -> None:
        config = _config(names=_names(version_table="versions", data_version_table="versions"))

        with pytest.raises(ValueError, match="version tables must differ"):
            config.validated()

    def test_the_document_carries_every_declared_name(self) -> None:
        config = _config(
            names=SchemaNames(
                guard="g1",
                readers="grp_r",
                writers="grp_w",
                version_table="v_struct",
                data_version_table="v_data",
            ),
            revoke_public=False,
        )

        assert config.document() == {
            "app_schema": "s1",
            "owner_role": "r_owner",
            "migrator_role": "r_migrator",
            "readers_role": "grp_r",
            "writers_role": "grp_w",
            "users": [
                {"name": "u_read", "login": True, "access": "read"},
                {"name": "u_write", "login": True, "access": "write"},
                {"name": "u_bypass", "login": True, "access": "bypass"},
            ],
            "revoke_public": False,
            "version_table": "v_struct",
            "data_version_table": "v_data",
            "auditor_role": "s1_auditor",
            "retention_months": None,
        }

    def test_the_document_omits_the_guard_name_and_every_password(self) -> None:
        document = _config().document()

        assert "loom_guard_s1" not in repr(document)
        assert "password" not in repr(document).lower()

    def test_the_configuration_and_the_passwords_travel_as_bound_parameters(self) -> None:
        assert CONFIGURE == "SELECT configure($1::jsonb)"
        assert SET_PASSWORD == "SELECT set_password_verifier($1, $2)"

    def test_the_minimum_server_version_is_postgres_14(self) -> None:
        assert MIN_SERVER_VERSION_NUM == 140000

    async def test_an_invalid_config_is_refused_before_connecting(self) -> None:
        config = _config(schema="my-schema")
        bootstrap = make(GuardBootstrap, config=config)
        database = make(DatabaseConfig, url=Dsn("postgresql+asyncpg://nobody@127.0.0.1:1/none"))

        with pytest.raises(ConfigError, match=r"stores\.default\.schema:.*identifier"):
            await bootstrap.apply(database, {})

    @pytest.mark.parametrize(
        ("guard", "rds_iam", "passwords", "refusal"),
        [
            ("loom_guard_s1", None, {}, "declares schema.guard"),
            (
                None,
                None,
                {"r_migrator": "pw", "u_read": "pw", "postgres": "pw"},
                "missing or unknown: postgres, u_bypass, u_write$",
            ),
            (None, AwsClientConfig(), {"u_read": "pw"}, "rds_iam: its logins have no password"),
        ],
        ids=["guarded", "mismatched-logins", "password-with-rds-iam"],
    )
    async def test_the_schema_bootstrap_refuses_before_connecting(
        self,
        guard: str | None,
        rds_iam: AwsClientConfig | None,
        passwords: dict[str, str],
        refusal: str,
    ) -> None:
        config = _config(names=dataclasses.replace(SchemaNames.derived("s1"), guard=guard))
        bootstrap = make(SchemaBootstrap, config=config)
        url = Dsn("postgresql+asyncpg://nobody@127.0.0.1:1/none")
        database = make(DatabaseConfig, url=url, rds_iam=rds_iam)

        with pytest.raises(ConfigError, match=refusal):
            await bootstrap.apply(database, passwords)

    def test_the_scram_verifier_has_the_postgres_shape_and_hides_the_password(self) -> None:
        verifier = SchemaAdministration.scram_sha256_verifier("s3cret", salt=SALT, iterations=4096)

        head, salt_part, keys = verifier.split("$")
        iterations, salt = salt_part.split(":")
        stored_key, server_key = keys.split(":")
        assert head == "SCRAM-SHA-256"
        assert iterations == "4096"
        assert base64.b64decode(salt) == SALT
        assert len(base64.b64decode(stored_key)) == 32
        assert len(base64.b64decode(server_key)) == 32
        assert "s3cret" not in verifier

    def test_the_same_password_and_salt_always_yield_the_same_verifier(self) -> None:
        a = SchemaAdministration.scram_sha256_verifier("pw", salt=SALT, iterations=4096)
        b = SchemaAdministration.scram_sha256_verifier("pw", salt=SALT, iterations=4096)

        assert a == b

    def test_a_different_salt_or_password_yields_a_different_verifier(self) -> None:
        base = SchemaAdministration.scram_sha256_verifier("pw", salt=SALT)

        assert SchemaAdministration.scram_sha256_verifier("pw", salt=b"fedcba9876543210") != base
        assert SchemaAdministration.scram_sha256_verifier("other", salt=SALT) != base

    def test_a_declared_auditor_and_retention_reach_the_document(self) -> None:
        config = _config(auditor="s1_readers_of_audit", audit_retention_months=24)

        assert config.document()["auditor_role"] == "s1_readers_of_audit"
        assert config.document()["retention_months"] == 24

    def test_a_retention_below_one_month_is_refused(self) -> None:
        config = _config(audit_retention_months=0)

        with pytest.raises(ValueError, match="retention_months"):
            config.validated()

    def test_the_auditor_must_not_share_a_name_with_another_role(self) -> None:
        config = _config(auditor="r_owner")

        with pytest.raises(ValueError, match="distinct names"):
            config.validated()
