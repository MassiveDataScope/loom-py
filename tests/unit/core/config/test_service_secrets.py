"""``${secret:<name>}``: a secret read by its name, opened only for the services that list it."""

from __future__ import annotations

import logging
import pickle

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.config.convert import dump_config
from loom.core.config.event import ConfigEvent
from loom.core.config.secrets import SecretGrant
from loom.core.errors import SecretNotGranted
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Dsn, Secret
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.loggers import CapturedLog
from tests.unit.core.config.conftest import ShopConfig


class PaymentsConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    api_key: Secret[str]
    url: Dsn
    timeout_s: int


class PlainPaymentsConfig(msgspec.Struct, kw_only=True):
    api_key: str
    timeout_s: int


class PaymentKeys(msgspec.Struct, kw_only=True):
    keys: list[str]


_GRANTED_TO_ORDERS = SecretGrant(frozenset())
_GRANTED_TO_STOREFRONT = SecretGrant(frozenset({"payment_api_key", "payment_url"}))


class TestGrantedSecret:
    def test_a_granted_secret_is_fetched_from_where_it_is_kept(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config()
        config.grant_secrets(_GRANTED_TO_STOREFRONT)

        payments = config.section("payments", PaymentsConfig)

        assert (payments.api_key.reveal(), payments.url.reveal()) == (
            "fetched-key",
            "https://pay.example/v1",
        )

    def test_a_granted_secret_is_fetched_once_for_every_read(
        self, shop_config: ShopConfig, caplog: pytest.LogCaptureFixture
    ) -> None:
        config = shop_config()
        config.grant_secrets(_GRANTED_TO_STOREFRONT)

        with caplog.at_level(logging.INFO, logger="loom.core.config.ssm"):
            config.section("payments", PaymentsConfig)
            config.section("payments", PaymentsConfig)

        fetched = CapturedLog(caplog, "loom.core.config.ssm").events
        assert [event for event, _fields in fetched] == [ConfigEvent.RESOLVER_FETCHED]

    def test_a_secret_kept_as_a_value_reads_its_text(self, shop_config: ShopConfig) -> None:
        config = shop_config(mail={"token": "${secret:mail_token}"})

        assert config.section("mail.token", Secret[str]).reveal() == "local-mail-token"


class TestClosedSecret:
    def test_a_service_reads_a_section_holding_a_secret_it_does_not_list(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config()
        config.grant_secrets(_GRANTED_TO_ORDERS)

        assert config.section("payments", PaymentsConfig).timeout_s == 5

    def test_nothing_is_fetched_for_a_secret_the_service_does_not_list(
        self, shop_config: ShopConfig, secret_island: FakeAwsIsland
    ) -> None:
        config = shop_config()
        config.grant_secrets(_GRANTED_TO_ORDERS)

        config.section("payments", PaymentsConfig)

        assert secret_island.built == []

    def test_revealing_a_secret_the_service_does_not_list_names_it(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config()
        config.grant_secrets(_GRANTED_TO_ORDERS)
        payments = config.section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted, match="add 'payment_api_key' to the secrets"):
            payments.api_key.reveal()

    def test_an_address_held_in_a_closed_secret_refuses_every_part(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config()
        config.grant_secrets(_GRANTED_TO_ORDERS)
        url = config.section("payments", PaymentsConfig).url

        with pytest.raises(SecretNotGranted, match="'payment_url'"):
            _ = url.scheme

    def test_a_closed_secret_is_masked_in_a_dump(self, shop_config: ShopConfig) -> None:
        config = shop_config()
        config.grant_secrets(_GRANTED_TO_ORDERS)

        dumped = dump_config(config.section("payments", PaymentsConfig))

        assert dumped == {"api_key": "***", "url": "***", "timeout_s": 5}

    def test_a_closed_secret_read_into_text_names_the_key(self, shop_config: ShopConfig) -> None:
        config = shop_config()
        config.grant_secrets(_GRANTED_TO_ORDERS)

        expected = "payments.api_key holds secret 'payment_api_key'"
        with pytest.raises(SecretNotGranted, match=expected):
            config.section("payments", PlainPaymentsConfig)

    def test_a_closed_secret_inside_a_list_of_text_names_its_index(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(rotation={"keys": ["old-key", "${secret:payment_api_key}"]})
        config.grant_secrets(_GRANTED_TO_ORDERS)

        with pytest.raises(SecretNotGranted, match=r"rotation\.keys\[1\] holds secret"):
            config.section("rotation", PaymentKeys)

    def test_a_closed_secret_written_inside_a_longer_text_fails_the_read(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(links={"pay": "https://pay.example/?key=${secret:payment_api_key}"})
        config.grant_secrets(_GRANTED_TO_ORDERS)

        with pytest.raises(ConfigError, match="'payment_api_key' is not granted"):
            config.section("links", dict)


class TestWhoOpensASecret:
    def test_without_a_service_every_secret_opens(self, shop_config: ShopConfig) -> None:
        config = shop_config()

        assert config.section("payments", PaymentsConfig).api_key.reveal() == "fetched-key"

    def test_the_service_app_entry_names_opens_only_its_secrets(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app={"name": "shop", "entry": "orders"})
        payments = config.section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted):
            payments.api_key.reveal()

    def test_a_grant_given_replaces_the_one_app_entry_names(self, shop_config: ShopConfig) -> None:
        config = shop_config(app={"name": "shop", "entry": "orders"})
        config.grant_secrets(_GRANTED_TO_STOREFRONT)

        assert config.section("payments", PaymentsConfig).api_key.reveal() == "fetched-key"

    def test_withdrawing_the_grant_given_returns_to_the_one_app_entry_names(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app={"name": "shop", "entry": "orders"})
        config.grant_secrets(_GRANTED_TO_STOREFRONT)
        config.grant_secrets(None)
        payments = config.section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted):
            payments.api_key.reveal()

    def test_reading_a_secret_secrets_does_not_declare_is_refused(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(mail={"token": "${secret:missing}"})

        with pytest.raises(ConfigError, match="secrets declares no secret 'missing'"):
            config.section("mail", dict)


class TestSecretNotGranted:
    def test_the_error_survives_pickling_and_is_not_retried(self) -> None:
        error = pickle.loads(pickle.dumps(SecretNotGranted("payment_api_key", "payments.api_key")))

        assert (type(error), error.name, error.key, error.is_retryable) == (
            SecretNotGranted,
            "payment_api_key",
            "payments.api_key",
            False,
        )
