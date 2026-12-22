"""The ``secrets`` section: one place per secret, read by its name."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.config.secrets import SecretGrant, SecretOrigin, SecretSource, ServiceSecrets
from tests.unit.core.config.conftest import CatalogOf
from tests.unit.core.config.doubles import YamlTree

_PAYMENT_KEY = {"payment_api_key": {"ssm": "/shop/storefront/payment-api-key"}}
_STORED_SHOP: dict[str, Any] = {
    "stores": {
        "default": {"backend": "sqlalchemy", "url": "${secrets:db_url}"},
        "reports": {"backend": "sqlalchemy", "url": "${app.reports_url}"},
        "settings": {"cursors": {"key": "${secrets:cursor_key}"}},
    },
    "app": {"reports_url": "${secrets:reports_url}"},
    "services": {
        "defaults": {"secrets": ["shared_key"], "stores": ["default"]},
        "storefront": {"stores": ["default"], "secrets": ["payment_api_key"]},
        "orders": {"stores": ["reports"]},
    },
}


class TestSecretEntries:
    @pytest.mark.parametrize(
        ("entry", "origin"),
        [
            ({"ssm": "/shop/key"}, SecretOrigin.SSM),
            ({"secretsmanager": "shop/key"}, SecretOrigin.SECRETS_MANAGER),
            ({"file": "/run/secrets/key.pem"}, SecretOrigin.FILE),
            ({"value": "local-key"}, SecretOrigin.VALUE),
        ],
        ids=["ssm", "secretsmanager", "file", "value"],
    )
    def test_each_secret_is_kept_in_the_one_place_it_writes(
        self, catalog_of: CatalogOf, entry: dict[str, str], origin: SecretOrigin
    ) -> None:
        assert catalog_of({"key": entry}).origins == {"key": origin}

    @pytest.mark.parametrize(
        ("entry", "message"),
        [
            ({}, "secrets.key must write one of ssm, secretsmanager, file, value"),
            (
                {"ssm": "/a", "secretsmanager": "b"},
                "secrets.key must write one of ssm, secretsmanager, file, value",
            ),
            ({"vault": "/a"}, "secrets.key"),
            ({"ssm": " "}, "secrets.key.ssm must not be empty"),
            ({"ssm": ""}, "secrets.key.ssm must not be empty"),
            ({"secretsmanager": ""}, "secrets.key.secretsmanager must not be empty"),
            ({"file": ""}, "secrets.key.file must not be empty"),
            ({"ssm": "${ssm:/a}"}, "secrets.key.ssm must be written as it is"),
            ({"ssm": "/shop/${env}/key"}, "secrets.key.ssm must be written as it is"),
            ({"value": "${secrets:other}"}, "secrets.key.value must be written as it is"),
            ({"file": "${oc.env:KEY_FILE}"}, "secrets.key.file must be written as it is"),
        ],
        ids=[
            "no-origin",
            "two-origins",
            "unknown-origin",
            "blank",
            "empty-ssm",
            "empty-secretsmanager",
            "empty-file",
            "resolver",
            "key",
            "value",
            "file",
        ],
    )
    def test_an_entry_that_names_no_single_place_is_refused(
        self, catalog_of: CatalogOf, entry: dict[str, str], message: str
    ) -> None:
        with pytest.raises(ConfigError, match=message):
            catalog_of({"key": entry})

    def test_a_variable_in_a_place_is_kept_as_written(self, catalog_of: CatalogOf) -> None:
        catalog = catalog_of({"key": {"ssm": "/shop/%LOOM_ENV%/key"}})

        assert catalog.source("key").path == "/shop/%LOOM_ENV%/key"

    def test_a_secret_kept_as_a_value_is_fetched_from_no_path(self, catalog_of: CatalogOf) -> None:
        assert catalog_of({"key": {"value": "local-key"}}).source("key").path is None

    @pytest.mark.parametrize("name", ["db-url", "1st_key", "shop/jwt"])
    def test_a_secret_no_placeholder_could_name_is_refused(
        self, catalog_of: CatalogOf, name: str
    ) -> None:
        with pytest.raises(ConfigError, match=f"secrets.{name} must be named by letters"):
            catalog_of({name: {"ssm": "/shop/key"}})

    def test_a_secret_kept_as_a_value_never_shows_in_its_repr(self) -> None:
        source = SecretSource.from_written("key", {"value": "local-secret"})

        assert "local-secret" not in f"{source!r} {source!s}"


class TestLayeredSecret:
    def test_a_later_file_replaces_the_whole_entry_of_a_secret(self, yaml_tree: YamlTree) -> None:
        base = yaml_tree.document({"secrets": {"key": {"secretsmanager": "shop/key"}}})
        local = yaml_tree.document({"secrets": {"key": {"value": "local-key"}}}, "local.yaml")

        catalog = ConfigContext.from_yaml(base, local).secrets

        assert catalog.origins == {"key": SecretOrigin.VALUE}


class TestGrant:
    def test_a_grant_naming_a_secret_secrets_does_not_declare_is_refused(
        self, catalog_of: CatalogOf
    ) -> None:
        catalog = catalog_of(_PAYMENT_KEY)
        grant = SecretGrant(frozenset({"payment_api_key", "mail_token"}))

        with pytest.raises(ConfigError, match="secrets declares no secret 'mail_token'"):
            catalog.require_declared(grant)


class TestServiceSecrets:
    def test_a_service_opens_what_it_lists_and_what_its_stores_read(self) -> None:
        grant = ServiceSecrets(_STORED_SHOP).grant("storefront")

        assert grant.names == frozenset({"payment_api_key", "db_url"})

    def test_a_store_copying_a_secret_from_another_key_opens_nothing(self) -> None:
        assert ServiceSecrets(_STORED_SHOP).grant("orders").names == frozenset()

    def test_the_settings_every_store_shares_open_nothing(self) -> None:
        grant = ServiceSecrets(_STORED_SHOP).grant("storefront")

        assert not grant.admits("cursor_key")

    def test_the_defaults_of_the_services_are_no_service(self) -> None:
        assert list(ServiceSecrets(_STORED_SHOP).declared) == ["storefront", "orders"]

    def test_a_service_that_is_not_declared_opens_nothing(self) -> None:
        assert ServiceSecrets(_STORED_SHOP).grant("billing").names == frozenset()
