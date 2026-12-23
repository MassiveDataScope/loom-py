"""``loom.secrets.*``: each secret read by its name, declared once, opened by its services."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config.secret_checks import (
    DEPLOYED_VALUE_CHECK,
    UNDECLARED_SECRET_CHECK,
    UNKNOWN_SERVICE_SECRET_CHECK,
    UNREAD_SECRET_CHECK,
)
from loom.core.environment import Environment
from tests.unit.core.config.conftest import SecretFindings

_DECLARED: dict[str, Any] = {
    "secrets": {"payment_api_key": {"ssm": "/shop/storefront/payment-api-key"}},
    "payments": {"api_key": "${secrets:payment_api_key}"},
    "services": {"storefront": {"secrets": ["payment_api_key"]}, "orders": {}},
}


class TestSecretChecks:
    @pytest.mark.parametrize(
        "check_id",
        [
            UNDECLARED_SECRET_CHECK,
            UNKNOWN_SERVICE_SECRET_CHECK,
            DEPLOYED_VALUE_CHECK,
            UNREAD_SECRET_CHECK,
        ],
    )
    def test_secrets_declared_and_listed_pass_every_check(
        self, findings: SecretFindings, check_id: str
    ) -> None:
        assert findings.of(check_id, _DECLARED) == []

    def test_reading_a_secret_secrets_does_not_declare_is_refused(
        self, findings: SecretFindings
    ) -> None:
        document = {**_DECLARED, "mail": {"token": "${secrets:mail_token}"}}

        assert findings.of(UNDECLARED_SECRET_CHECK, document) == [
            "mail.token reads 'mail_token', a secret secrets does not declare."
        ]

    def test_a_service_listing_a_secret_secrets_does_not_declare_is_refused(
        self, findings: SecretFindings
    ) -> None:
        services = {"storefront": {"secrets": ["payment_api_key", "mail_token"]}}

        assert findings.of(UNKNOWN_SERVICE_SECRET_CHECK, {**_DECLARED, "services": services}) == [
            "services.storefront lists 'mail_token', a secret secrets does not declare."
        ]

    def test_a_secret_written_as_a_value_is_refused_in_a_deployed_environment(
        self, findings: SecretFindings
    ) -> None:
        document = {**_DECLARED, "secrets": {"payment_api_key": {"value": "local-key"}}}

        assert findings.of(DEPLOYED_VALUE_CHECK, document, Environment.DEVELOPMENT) == [
            "secrets.payment_api_key.value writes the secret itself in the development environment."
        ]

    def test_a_secret_written_as_a_value_passes_locally(self, findings: SecretFindings) -> None:
        document = {**_DECLARED, "secrets": {"payment_api_key": {"value": "local-key"}}}

        assert findings.of(DEPLOYED_VALUE_CHECK, document, Environment.LOCAL) == []

    def test_a_secret_no_service_lists_is_warned_about(self, findings: SecretFindings) -> None:
        services = {"storefront": {}, "orders": {}}

        assert findings.of(UNREAD_SECRET_CHECK, {**_DECLARED, "services": services}) == [
            "secrets.payment_api_key is opened by no service, so no deployed service can read it."
        ]

    def test_a_secret_a_store_reads_is_opened_by_the_services_of_the_store(
        self, findings: SecretFindings
    ) -> None:
        document = {
            **_DECLARED,
            "stores": {"default": {"backend": "sqlalchemy", "url": "${secrets:payment_api_key}"}},
            "services": {"storefront": {"stores": ["default"]}, "orders": {}},
        }

        assert findings.of(UNREAD_SECRET_CHECK, document) == []

    def test_a_store_reading_a_secret_secrets_does_not_declare_is_refused(
        self, findings: SecretFindings
    ) -> None:
        stores = {"default": {"backend": "sqlalchemy", "url": "${secrets:db_url}"}}

        assert findings.of(UNDECLARED_SECRET_CHECK, {**_DECLARED, "stores": stores}) == [
            "stores.default.url reads 'db_url', a secret secrets does not declare."
        ]

    def test_without_services_an_unlisted_secret_is_not_warned_about(
        self, findings: SecretFindings
    ) -> None:
        document = {key: value for key, value in _DECLARED.items() if key != "services"}

        assert findings.of(UNREAD_SECRET_CHECK, document) == []
