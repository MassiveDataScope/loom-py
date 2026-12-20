"""The ``secrets`` section: one place per secret, read by its name and never copied."""

from __future__ import annotations

import pytest

from loom.core.config import ConfigError
from loom.core.config.secrets import SecretGrant, SecretOrigin, SecretSource
from tests.unit.core.config.conftest import CatalogOf

_PAYMENT_KEY = {"payment_api_key": {"ssm": "/shop/storefront/payment-api-key"}}


class TestSecretEntries:
    @pytest.mark.parametrize(
        ("entry", "origin"),
        [
            ({"ssm": "/shop/key"}, SecretOrigin.SSM),
            ({"secretsmanager": "shop/key"}, SecretOrigin.SECRETS_MANAGER),
            ({"value": "local-key"}, SecretOrigin.VALUE),
        ],
        ids=["ssm", "secretsmanager", "value"],
    )
    def test_each_secret_is_kept_in_the_one_place_it_writes(
        self, catalog_of: CatalogOf, entry: dict[str, str], origin: SecretOrigin
    ) -> None:
        assert catalog_of({"key": entry}).origins == {"key": origin}

    @pytest.mark.parametrize(
        ("entry", "message"),
        [
            ({}, "secrets.key must write one of ssm, secretsmanager, value"),
            (
                {"ssm": "/a", "secretsmanager": "b"},
                "secrets.key must write one of ssm, secretsmanager, value",
            ),
            ({"vault": "/a"}, "secrets.key"),
            ({"ssm": " "}, "secrets.key.ssm must not be empty"),
            ({"ssm": "${ssm:/a}"}, "secrets.key.ssm must be written as it is"),
            ({"ssm": "/shop/${env}/key"}, "secrets.key.ssm must be written as it is"),
            ({"value": "${secret:other}"}, "secrets.key.value must be written as it is"),
        ],
        ids=["no-origin", "two-origins", "unknown-origin", "blank", "resolver", "key", "value"],
    )
    def test_an_entry_that_names_no_single_place_is_refused(
        self, catalog_of: CatalogOf, entry: dict[str, str], message: str
    ) -> None:
        with pytest.raises(ConfigError, match=message):
            catalog_of({"key": entry})

    def test_a_variable_in_a_place_is_kept_as_written(self, catalog_of: CatalogOf) -> None:
        catalog = catalog_of({"key": {"ssm": "/shop/%LOOM_ENV%/key"}})

        assert catalog.source("key").locator == "/shop/%LOOM_ENV%/key"

    def test_a_secret_kept_as_a_value_never_shows_in_its_repr(self) -> None:
        source = SecretSource.from_written("key", {"value": "local-secret"})

        assert "local-secret" not in f"{source!r} {source!s}"


class TestNoCopy:
    @pytest.mark.parametrize(
        "copy",
        [
            "${secrets.payment_api_key.ssm}",
            "${oc.select:secrets.payment_api_key.ssm}",
            "${oc.deprecated:secrets.payment_api_key.ssm}",
        ],
        ids=["key", "select", "deprecated"],
    )
    def test_a_value_copying_where_a_secret_is_kept_is_refused(
        self, catalog_of: CatalogOf, copy: str
    ) -> None:
        with pytest.raises(
            ConfigError, match=r"payments\.api_key copies secrets\.payment_api_key\.ssm"
        ):
            catalog_of(_PAYMENT_KEY, payments={"api_key": copy})

    def test_a_secret_copying_another_is_refused(self, catalog_of: CatalogOf) -> None:
        secrets = {**_PAYMENT_KEY, "copy": {"ssm": "${..payment_api_key.ssm}"}}

        with pytest.raises(ConfigError, match=r"secrets\.copy\.ssm copies"):
            catalog_of(secrets)

    def test_a_value_selecting_a_key_named_by_a_placeholder_is_refused(
        self, catalog_of: CatalogOf
    ) -> None:
        sections = {"target": "secrets.payment_api_key.ssm", "copy": "${oc.select:${target}}"}

        with pytest.raises(
            ConfigError, match="copy names the section it copies with a placeholder"
        ):
            catalog_of(_PAYMENT_KEY, **sections)

    def test_a_value_calling_a_resolver_named_by_a_placeholder_is_refused(
        self, catalog_of: CatalogOf
    ) -> None:
        sections = {"which": "oc.select", "copy": "${${which}:secrets.payment_api_key.ssm}"}

        with pytest.raises(ConfigError, match="copy names its resolver with a placeholder"):
            catalog_of(_PAYMENT_KEY, **sections)

    def test_a_value_reading_a_secret_by_its_name_is_no_copy(self, catalog_of: CatalogOf) -> None:
        catalog = catalog_of(_PAYMENT_KEY, payments={"api_key": "${secret:payment_api_key}"})

        assert list(catalog.origins) == ["payment_api_key"]


class TestGrant:
    def test_a_grant_naming_a_secret_secrets_does_not_declare_is_refused(
        self, catalog_of: CatalogOf
    ) -> None:
        catalog = catalog_of(_PAYMENT_KEY)

        with pytest.raises(ConfigError, match="secrets declares no secret 'mail_token'"):
            catalog.require_declared(SecretGrant(frozenset({"payment_api_key", "mail_token"})))
