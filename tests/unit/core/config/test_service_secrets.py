"""``${secrets:<name>}``: a secret read by its name, opened only for the services that open it."""

from __future__ import annotations

import copy
import logging
import pickle

import msgspec
import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.config.convert import dump_config
from loom.core.config.errors import SecretFieldError
from loom.core.config.event import ConfigEvent
from loom.core.environment import Environment
from loom.core.errors import SecretNotGranted
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Dsn, RedactedMap, Secret, SecretRef
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.loggers import CapturedLog
from tests.unit.core.config.conftest import SHOP_SECRETS, ShopConfig
from tests.unit.core.config.doubles import FixedSecretReader, RecordingFileSystem, YamlTree


class PaymentsConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    api_key: Secret[str]
    url: Dsn
    timeout_s: int


class PlainPaymentsConfig(msgspec.Struct, kw_only=True):
    api_key: str
    timeout_s: int


class LoosePaymentsConfig(msgspec.Struct, kw_only=True):
    api_key: object
    timeout_s: int


class PaymentKeys(msgspec.Struct, kw_only=True):
    keys: list[str]


class DriverOptions(LoomFrozenStruct, frozen=True, kw_only=True):
    options: RedactedMap


class AddressedPayments(LoomFrozenStruct, frozen=True, kw_only=True):
    api_key: Secret[str]
    url: Dsn


class PortConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    port: Secret[int]


class StoreAddress(LoomFrozenStruct, frozen=True, kw_only=True):
    backend: str
    url: Dsn


_SERVING_ORDERS = {"name": "shop", "entry": "orders"}
_SERVING_STOREFRONT = {"name": "shop", "entry": "storefront"}
_STORED = {
    "secrets": {**SHOP_SECRETS["secrets"], "db_url": {"value": "sqlite+aiosqlite:///shop.db"}},
    "stores": {"default": {"backend": "sqlalchemy", "url": "${secrets:db_url}"}},
    "services": {"storefront": {"stores": ["default"]}, "orders": {}},
}


class TestGrantedSecret:
    def test_a_granted_secret_is_fetched_from_where_it_is_kept(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app=_SERVING_STOREFRONT)

        payments = config.section("payments", PaymentsConfig)

        assert (payments.api_key.reveal(), payments.url.reveal()) == (
            "fetched-key",
            "https://pay.example/v1",
        )

    def test_a_granted_secret_is_fetched_once_for_every_read(
        self, shop_config: ShopConfig, caplog: pytest.LogCaptureFixture
    ) -> None:
        config = shop_config(app=_SERVING_STOREFRONT)

        with caplog.at_level(logging.INFO, logger="loom.core.config.ssm"):
            config.section("payments", PaymentsConfig).api_key.reveal()
            config.section("payments", PaymentsConfig).api_key.reveal()

        fetched = CapturedLog(caplog, "loom.core.config.ssm").events
        assert [event for event, _fields in fetched] == [ConfigEvent.RESOLVER_FETCHED]

    def test_a_secret_kept_as_a_value_reads_its_text(self, shop_config: ShopConfig) -> None:
        config = shop_config(mail={"token": "${secrets:mail_token}"})

        assert config.section("mail.token", Secret[str]).reveal() == "local-mail-token"


class TestReferenceWithoutGrant:
    def test_a_service_reads_a_section_holding_a_secret_it_does_not_list(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app=_SERVING_ORDERS)

        assert config.section("payments", PaymentsConfig).timeout_s == 5

    def test_nothing_is_fetched_for_a_secret_the_service_does_not_list(
        self, shop_config: ShopConfig, secret_island: FakeAwsIsland
    ) -> None:
        payments = shop_config(app=_SERVING_ORDERS).section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted):
            payments.api_key.reveal()
        assert secret_island.built == []

    def test_revealing_a_secret_the_service_does_not_list_names_it(
        self, shop_config: ShopConfig
    ) -> None:
        payments = shop_config(app=_SERVING_ORDERS).section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted, match="add 'payment_api_key' to the secrets"):
            payments.api_key.reveal()

    def test_an_address_held_in_a_secret_not_granted_refuses_every_part(
        self, shop_config: ShopConfig
    ) -> None:
        url = shop_config(app=_SERVING_ORDERS).section("payments", PaymentsConfig).url

        with pytest.raises(SecretNotGranted, match="'payment_url'"):
            _ = url.scheme

    def test_a_reference_is_masked_in_a_dump(self, shop_config: ShopConfig) -> None:
        config = shop_config(app=_SERVING_ORDERS)

        dumped = dump_config(config.section("payments", PaymentsConfig))

        assert dumped == {"api_key": "***", "url": "***", "timeout_s": 5}


class TestReferenceField:
    @pytest.mark.parametrize(
        "app", [_SERVING_ORDERS, _SERVING_STOREFRONT], ids=["not-granted", "granted"]
    )
    def test_a_secret_read_into_text_names_the_key(
        self, shop_config: ShopConfig, secret_island: FakeAwsIsland, app: dict[str, str]
    ) -> None:
        config = shop_config(app=app)

        expected = "payments.api_key reads secret 'payment_api_key'"
        with pytest.raises(SecretFieldError, match=expected):
            config.section("payments", PlainPaymentsConfig)
        assert secret_island.built == []

    def test_a_secret_inside_a_list_of_text_names_its_index(self, shop_config: ShopConfig) -> None:
        config = shop_config(
            app=_SERVING_STOREFRONT, rotation={"keys": ["old-key", "${secrets:payment_api_key}"]}
        )

        with pytest.raises(SecretFieldError, match=r"rotation\.keys\.1 reads secret"):
            config.section("rotation", PaymentKeys)

    def test_a_secret_inside_a_mapping_of_text_names_its_key(self, shop_config: ShopConfig) -> None:
        config = shop_config(headers={"x-api-key": "${secrets:mail_token}"})

        with pytest.raises(SecretFieldError, match=r"headers\.x-api-key reads secret"):
            config.section("headers", dict[str, str])

    def test_an_object_field_holds_the_reference(self, shop_config: ShopConfig) -> None:
        loose = shop_config(app=_SERVING_STOREFRONT).section("payments", LoosePaymentsConfig)

        assert loose.api_key == SecretRef("payment_api_key")
        assert isinstance(loose.api_key, SecretRef)
        assert loose.api_key.reveal() == "fetched-key"

    def test_a_free_mapping_reveals_the_secrets_it_holds(self, shop_config: ShopConfig) -> None:
        config = shop_config(
            app=_SERVING_STOREFRONT,
            driver={"options": {"auth": {"token": "${secrets:payment_api_key}"}, "retries": 3}},
        )

        options = config.section("driver", DriverOptions).options

        assert options.reveal() == {"auth": {"token": "fetched-key"}, "retries": 3}

    def test_a_section_read_as_a_mapping_keeps_the_reference(
        self, shop_config: ShopConfig, secret_island: FakeAwsIsland
    ) -> None:
        payments = shop_config(app=_SERVING_ORDERS).section("payments", dict)

        assert payments["api_key"] == SecretRef("payment_api_key")
        assert secret_island.built == []


class TestNothingReadBeforeReveal:
    def test_loading_reading_and_copying_read_no_secret(
        self,
        shop_config: ShopConfig,
        secret_island: FakeAwsIsland,
        recording_files: RecordingFileSystem,
    ) -> None:
        recording_files.pipe("/keys/mail.txt", b"mail-token")
        config = shop_config(
            secrets={**SHOP_SECRETS["secrets"], "mail_token": {"file": "memory:///keys/mail.txt"}},
            mail={"token": "${secrets:mail_token}"},
        )

        payments = config.section("payments", PaymentsConfig)
        copy.deepcopy(payments)
        config.section("mail.token", Secret[str])
        config.section_optional("payments", dict)
        (config.has("payments.api_key"), config.raw("payments"), config.document())
        config.serving("orders").section("payments", PaymentsConfig)

        assert (secret_island.built, recording_files.opened) == ([], [])

    def test_revealing_reads_each_secret_where_it_is_kept(
        self,
        shop_config: ShopConfig,
        secret_island: FakeAwsIsland,
        recording_files: RecordingFileSystem,
    ) -> None:
        recording_files.pipe("/keys/mail.txt", b"mail-token")
        config = shop_config(
            secrets={**SHOP_SECRETS["secrets"], "mail_token": {"file": "memory:///keys/mail.txt"}},
            mail={"token": "${secrets:mail_token}"},
        )

        config.section("payments", PaymentsConfig).api_key.reveal()
        config.section("mail.token", Secret[str]).reveal()

        assert ([service for service, _ in secret_island.built], recording_files.opened) == (
            ["ssm"],
            ["/keys/mail.txt"],
        )


class TestRevealedType:
    @pytest.fixture
    def numeric_secret(self, yaml_tree: YamlTree) -> ConfigContext:
        document = {
            "secrets": {"api_key": {"ssm": "/shop/api-key"}},
            "payments": {"api_key": "${secrets:api_key}", "url": "${secrets:api_key}"},
        }
        return ConfigContext.from_yaml(
            yaml_tree.document(document), secret_reader=FixedSecretReader(4242)
        )

    def test_a_secret_of_another_type_than_its_field_fails_at_reveal(
        self, numeric_secret: ConfigContext
    ) -> None:
        payments = numeric_secret.section("payments", AddressedPayments)

        with pytest.raises(ConfigError, match="secret 'api_key' is not a valid str") as refused:
            payments.api_key.reveal()
        assert "4242" not in str(refused.value)

    def test_an_address_of_another_type_than_text_fails_at_reveal(
        self, numeric_secret: ConfigContext
    ) -> None:
        payments = numeric_secret.section("payments", AddressedPayments)

        with pytest.raises(ConfigError, match="secret 'api_key' is not a valid str"):
            payments.url.reveal()

    def test_a_secret_is_read_as_the_type_of_its_field(self, yaml_tree: YamlTree) -> None:
        document = {"secrets": {"port": {"value": "5432"}}, "db": {"port": "${secrets:port}"}}
        config = ConfigContext.from_yaml(yaml_tree.document(document))

        assert config.section("db", PortConfig).port.reveal() == 5432


class TestLiteralSecret:
    _LITERAL = {"payments": {"api_key": "live-inline-key", "url": "https://pay.example"}}
    _LITERAL_ADDRESS = {"store": {"backend": "sqlalchemy", "url": "postgresql://app:pw@db/shop"}}
    _OPEN_ADDRESS = {"store": {"backend": "sqlalchemy", "url": "redis://cache:6379/0"}}

    def test_a_secret_written_in_a_deployed_configuration_is_refused(
        self, yaml_tree: YamlTree, deployed_environment: Environment
    ) -> None:
        config = ConfigContext.from_yaml(
            yaml_tree.document(self._LITERAL), environment=deployed_environment
        )

        with pytest.raises(ConfigError, match=r"declare secrets\.<name>") as refused:
            config.section("payments", AddressedPayments)
        assert "api_key" in str(refused.value)
        assert "live-inline-key" not in str(refused.value)

    def test_a_secret_written_outside_a_deployed_environment_is_read(
        self, yaml_tree: YamlTree, local_environment: Environment
    ) -> None:
        config = ConfigContext.from_yaml(
            yaml_tree.document(self._LITERAL), environment=local_environment
        )

        assert config.section("payments", AddressedPayments).api_key.reveal() == "live-inline-key"

    def test_an_address_written_with_its_password_in_a_deployed_configuration_is_refused(
        self, yaml_tree: YamlTree, deployed_environment: Environment
    ) -> None:
        config = ConfigContext.from_yaml(
            yaml_tree.document(self._LITERAL_ADDRESS), environment=deployed_environment
        )

        with pytest.raises(ConfigError, match=r"declare secrets\.<name>") as refused:
            config.section("store", StoreAddress)
        assert "pw@" not in str(refused.value)

    def test_an_address_without_a_password_in_a_deployed_configuration_is_read(
        self, yaml_tree: YamlTree, deployed_environment: Environment
    ) -> None:
        config = ConfigContext.from_yaml(
            yaml_tree.document(self._OPEN_ADDRESS), environment=deployed_environment
        )

        assert config.section("store", StoreAddress).url.reveal() == "redis://cache:6379/0"

    def test_a_secret_declared_as_a_value_still_loads_for_its_deploy_check(
        self, yaml_tree: YamlTree, deployed_environment: Environment
    ) -> None:
        document = {"secrets": {"api_key": {"value": "x"}}, "token": "${secrets:api_key}"}
        config = ConfigContext.from_yaml(
            yaml_tree.document(document), environment=deployed_environment
        )

        assert config.section("token", Secret[str]).reveal() == "x"

    @pytest.mark.usefixtures("local_process")
    def test_the_deployed_environment_given_wins_over_a_local_process(
        self, yaml_tree: YamlTree, deployed_environment: Environment
    ) -> None:
        config = ConfigContext.for_application(
            yaml_tree.document(self._LITERAL), environment=deployed_environment
        )

        with pytest.raises(ConfigError, match=r"declare secrets\.<name>"):
            config.section("payments", AddressedPayments)

    @pytest.mark.usefixtures("unset_process")
    def test_the_local_environment_given_wins_over_a_process_read_as_production(
        self, yaml_tree: YamlTree, local_environment: Environment
    ) -> None:
        config = ConfigContext.for_application(
            yaml_tree.document(self._LITERAL), environment=local_environment
        )

        assert config.section("payments", AddressedPayments).api_key.reveal() == "live-inline-key"


class TestWhoOpensASecret:
    def test_without_a_service_every_secret_opens(self, shop_config: ShopConfig) -> None:
        config = shop_config()

        assert config.section("payments", PaymentsConfig).api_key.reveal() == "fetched-key"

    def test_the_service_app_entry_names_opens_only_its_secrets(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app=_SERVING_ORDERS)
        payments = config.section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted):
            payments.api_key.reveal()

    def test_the_fastapi_entry_opens_every_secret(self, shop_config: ShopConfig) -> None:
        config = shop_config(app={"name": "shop", "entry": "fastapi"})

        assert config.section("payments", PaymentsConfig).api_key.reveal() == "fetched-key"

    def test_an_app_entry_naming_no_declared_service_opens_no_secret(
        self, shop_config: ShopConfig, secret_island: FakeAwsIsland
    ) -> None:
        config = shop_config(app={"name": "shop", "entry": "oders"})

        payments = config.section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted):
            payments.api_key.reveal()
        assert secret_island.built == []

    def test_an_app_entry_written_as_a_placeholder_is_refused(
        self, shop_config: ShopConfig
    ) -> None:
        app = {"name": "shop", "entry": "${selected}"}

        with pytest.raises(ConfigError, match="app.entry is '\\$\\{selected\\}'"):
            shop_config(app=app, selected="orders")

    def test_an_app_entry_written_as_a_placeholder_is_refused_without_services(
        self, shop_config: ShopConfig
    ) -> None:
        app = {"name": "shop", "entry": "${selected}"}

        with pytest.raises(ConfigError, match="app.entry is '\\$\\{selected\\}'"):
            shop_config(app=app, selected="orders", services={})

    def test_reading_a_secret_secrets_does_not_declare_is_refused(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(mail={"token": "${secrets:missing}"})

        with pytest.raises(ConfigError, match="secrets declares no secret 'missing'"):
            config.section("mail", dict)


class TestServingGrant:
    def test_a_configuration_serving_another_service_opens_its_secrets(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app=_SERVING_ORDERS).serving("storefront")

        assert config.section("payments", PaymentsConfig).api_key.reveal() == "fetched-key"

    def test_serving_another_service_keeps_the_grant_of_the_configuration(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app=_SERVING_ORDERS)
        config.serving("storefront")
        payments = config.section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted):
            payments.api_key.reveal()

    def test_serving_another_service_after_a_cached_aws_read_composes(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app=_SERVING_STOREFRONT)
        config.section("payments", PaymentsConfig)

        served = config.serving("orders")

        assert served.section("payments", PaymentsConfig).timeout_s == 5

    def test_serving_another_service_after_a_cached_aws_read_keeps_its_secret_refused(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app=_SERVING_STOREFRONT)
        config.section("payments", PaymentsConfig)

        payments = config.serving("orders").section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted):
            payments.api_key.reveal()

    def test_serving_a_service_listing_an_undeclared_secret_is_refused(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(services={"orders": {"secrets": ["missing"]}})

        with pytest.raises(ConfigError, match="secrets declares no secret 'missing'"):
            config.serving("orders")


class TestLiteralSource:
    def test_a_source_pointing_at_another_key_is_refused(self, shop_config: ShopConfig) -> None:
        with pytest.raises(ConfigError, match=r"secrets\.alias_key\.ssm must be written as it is"):
            shop_config(
                secrets={"alias_key": {"ssm": "${alias}"}, "payment_api_key": {"ssm": "/shop/key"}},
                alias="${secrets:payment_api_key}",
                mail={"token": "${secrets:alias_key}"},
            )

    def test_a_secret_the_service_does_not_list_resolves_nothing(
        self, shop_config: ShopConfig, secret_island: FakeAwsIsland
    ) -> None:
        config = shop_config(
            app=_SERVING_ORDERS,
            secrets={"unguarded": {"ssm": "/unguarded"}},
            mail={"token": "${secrets:unguarded}"},
        )

        config.section("mail.token", Secret[str])

        assert secret_island.built == []


class TestSecretNotGranted:
    def test_the_error_survives_pickling_and_is_not_retried(self) -> None:
        error = pickle.loads(pickle.dumps(SecretNotGranted("payment_api_key", "payments.api_key")))

        assert (type(error), error.name, error.key, error.is_retryable) == (
            SecretNotGranted,
            "payment_api_key",
            "payments.api_key",
            False,
        )


class TestStoreGrant:
    def test_a_service_opening_a_store_opens_the_secret_it_reads(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app=_SERVING_STOREFRONT, **_STORED)

        store = config.section("stores.default", StoreAddress)

        assert store.url.reveal() == "sqlite+aiosqlite:///shop.db"

    def test_a_service_not_opening_the_store_leaves_its_secret_closed(
        self, shop_config: ShopConfig
    ) -> None:
        config = shop_config(app=_SERVING_ORDERS, **_STORED)
        store = config.section("stores.default", StoreAddress)

        with pytest.raises(SecretNotGranted, match="'db_url'"):
            store.url.reveal()
