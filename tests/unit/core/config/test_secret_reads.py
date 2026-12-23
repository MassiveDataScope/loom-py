"""Every file reads a secret by its name, ``${secrets:<name>}``, before anything resolves."""

from __future__ import annotations

import pytest

from loom.connections.aws import AwsSecretReader
from loom.core.config import ConfigContext, ConfigError
from loom.core.config.loader import load_config
from loom.core.config.secret_reads import SecretReads
from tests.helpers.aws_island import FakeAwsIsland
from tests.unit.core.config.conftest import SHOP_SECRETS, ShopFile
from tests.unit.core.config.doubles import RecordingFileSystem, YamlTree

_PLACES = pytest.mark.parametrize(
    "key", ["app.name", "includes", "stores.settings.cursors.key"], ids=str
)


class TestFetchByPathRefused:
    @_PLACES
    @pytest.mark.parametrize(
        ("text", "resolver", "origin"),
        [
            ("${ssm:/shop/storefront/payment-api-key}", "ssm", "ssm"),
            ("${secretsmanager:/shop/storefront/payment-url}", "secretsmanager", "secretsmanager"),
            ("${secrets:/shop/storefront/payment-url}", "secrets", "secretsmanager"),
            ("${file:/run/secrets/payment-key.pem}", "file", "file"),
        ],
        ids=["ssm", "secretsmanager", "secrets-path", "file"],
    )
    def test_a_value_fetching_by_a_path_fails_naming_how_to_declare_it(
        self, shop_file: ShopFile, key: str, text: str, resolver: str, origin: str
    ) -> None:
        expected = (
            rf"{key}(\.0)? reads \$\{{{resolver}:\.\.\.\}}, which fetches by a path and would "
            rf"reach every service: declare secrets\.<name>: \{{{origin}: <path>\}} and read "
            r"\$\{secrets:<name>\}"
        )

        path = shop_file(key, text)

        with pytest.raises(ConfigError, match=expected):
            load_config(path)

    @_PLACES
    def test_a_value_fetching_by_a_path_calls_no_aws_resolver(
        self, shop_file: ShopFile, secret_island: FakeAwsIsland, key: str
    ) -> None:
        path = shop_file(key, "${secrets:/shop/storefront/payment-url}")

        with pytest.raises(ConfigError):
            load_config(path)

        assert secret_island.built == []

    def test_the_refusal_names_the_file(self, shop_file: ShopFile) -> None:
        path = shop_file("app.name", "${ssm:/shop/key}")

        with pytest.raises(ConfigError, match=f"Failed to load configuration file '{path}'"):
            load_config(path)


class TestResolverNamedByPlaceholderRefused:
    @_PLACES
    def test_a_resolver_named_by_a_placeholder_is_refused(
        self, shop_file: ShopFile, key: str
    ) -> None:
        path = shop_file(key, "${${which}:payment_api_key}")

        expected = rf"{key}(\.0)? names its resolver with a placeholder"
        with pytest.raises(ConfigError, match=expected):
            load_config(path)

    @_PLACES
    def test_a_resolver_named_by_a_placeholder_calls_no_aws_resolver(
        self, shop_file: ShopFile, secret_island: FakeAwsIsland, key: str
    ) -> None:
        path = shop_file(key, "${${which}:payment_api_key}")

        with pytest.raises(ConfigError):
            load_config(path)

        assert secret_island.built == []


class TestFileReadRefused:
    @_PLACES
    def test_a_file_read_by_its_path_is_never_opened(
        self, shop_file: ShopFile, recording_files: RecordingFileSystem, key: str
    ) -> None:
        recording_files.pipe("/shop/payment-key.pem", b"key")
        path = shop_file(key, "${file:memory:///shop/payment-key.pem}")

        with pytest.raises(ConfigError, match="declare secrets"):
            load_config(path)

        assert recording_files.opened == []


class TestSecretInIncludesRefused:
    def test_an_include_reading_a_secret_by_its_name_is_refused(self, shop_file: ShopFile) -> None:
        path = shop_file("includes", "${secrets:payment_api_key}/shared.yaml")

        expected = r"includes\.0 is an include entry that copies a key or calls a resolver"
        with pytest.raises(ConfigError, match=expected):
            load_config(path)

    def test_an_include_reading_a_secret_calls_no_aws_resolver(
        self, shop_file: ShopFile, secret_island: FakeAwsIsland
    ) -> None:
        path = shop_file("includes", "${secrets:payment_api_key}/shared.yaml")

        with pytest.raises(ConfigError):
            load_config(path)

        assert secret_island.built == []

    def test_an_include_copying_a_key_that_reads_a_secret_calls_no_aws_resolver(
        self, yaml_tree: YamlTree, secret_island: FakeAwsIsland
    ) -> None:
        document = {
            **SHOP_SECRETS,
            "shared_path": "${secrets:payment_api_key}",
            "includes": ["${oc.select:shared_path}"],
        }

        path = yaml_tree.document(document)

        with pytest.raises(ConfigError, match="copies a key or calls a resolver"):
            load_config(path)

        assert secret_island.built == []

    @pytest.mark.parametrize(
        ("entry", "kind"), [(123, "int"), ({"x": "shared.yaml"}, "dict")], ids=["int", "mapping"]
    )
    def test_an_include_entry_that_is_not_text_is_refused(
        self, yaml_tree: YamlTree, entry: object, kind: str
    ) -> None:
        document = {**SHOP_SECRETS, "includes": [entry]}
        path = yaml_tree.document(document)

        with pytest.raises(ConfigError, match=rf"includes\.0 is a {kind}, not a path"):
            load_config(path)

    def test_an_include_reading_a_variable_still_loads(
        self, shop_file: ShopFile, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SHARED_FILE", "shared.yaml")

        loaded = load_config(shop_file("includes", "${oc.env:SHARED_FILE}"))

        assert "shared" in loaded


class TestKeyedCollectionReadAsWritten:
    def test_a_keyed_collection_written_as_a_secret_calls_no_aws_resolver(
        self, yaml_tree: YamlTree, secret_island: FakeAwsIsland
    ) -> None:
        document = {**SHOP_SECRETS, "tables": "${secrets:payment_api_key}"}
        path = yaml_tree.document(document)

        with pytest.raises(ConfigError, match="tables is a placeholder"):
            load_config(path, keyed_collections=("tables",))

        assert secret_island.built == []


class TestNameOrPath:
    @pytest.mark.parametrize(
        "text",
        [
            "${secrets:payment_api_key}",
            "${ secrets : payment_api_key }",
            "${secrets:'payment_api_key'}",
            "before ${secrets:payment_api_key} after",
        ],
        ids=["plain", "spaces", "quoted", "embedded"],
    )
    def test_a_secret_name_is_read_by_name(self, text: str) -> None:
        assert [name for _key, name in SecretReads({"key": text}).names()] == ["payment_api_key"]

    @pytest.mark.parametrize(
        "text",
        [
            "https://pay.example/?key=${secrets:payment_api_key}",
            "${secrets:payment_api_key}${secrets:payment_url}",
            "${oc.select:${secrets:payment_api_key},none}",
        ],
        ids=["embedded", "two", "nested"],
    )
    def test_a_secret_inside_a_longer_text_is_refused_at_load(
        self, shop_file: ShopFile, secret_island: FakeAwsIsland, text: str
    ) -> None:
        path = shop_file("mail.token", text)

        with pytest.raises(ConfigError, match=r"mail\.token writes \$\{secrets:payment_api_key\}"):
            load_config(path)
        assert secret_island.built == []

    @pytest.mark.parametrize(
        "text",
        [
            "${secrets:/shop/jwt}",
            "${secrets:shop/jwt}",
            "${secrets:jwt.key}",
            "${secrets:payment-api-key}",
            "${secrets:1st}",
            "${secrets:${oc.env:NAME}}",
            "${secrets:payment_api_key,other}",
            "${secrets:}",
        ],
        ids=["path", "relative-path", "json-tail", "hyphen", "digit", "nested", "two", "empty"],
    )
    def test_anything_but_a_name_is_read_as_a_loom_11_path(self, text: str) -> None:
        reads = SecretReads({"key": text})

        with pytest.raises(ConfigError, match=r"declare secrets\.<name>: \{secretsmanager"):
            reads.require_by_name()

    def test_a_name_secrets_does_not_declare_fails_when_read(self, shop_file: ShopFile) -> None:
        config = ConfigContext.from_yaml(
            shop_file("mail.token", "${secrets:jwt}"), secret_reader=AwsSecretReader()
        )

        with pytest.raises(ConfigError, match="secrets declares no secret 'jwt': declare"):
            config.section("mail", dict)

    def test_a_value_copying_where_a_secret_is_kept_reads_no_secret(
        self, shop_file: ShopFile
    ) -> None:
        config = ConfigContext.from_yaml(
            shop_file("mail.token", "${secrets.payment_api_key.ssm}"),
            secret_reader=AwsSecretReader(),
        )

        assert config.section("mail.token", str) == "/shop/storefront/payment-api-key"
