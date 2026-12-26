"""The top-level ``aws:`` section: every AWS product inherits it, key by key."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Any, Final, NotRequired, Required
from unittest.mock import MagicMock

import msgspec
import pytest
from typing_extensions import ReadOnly

from loom.connections.aws import AwsSecretReader, SsmParameterReader
from loom.core.config import ConfigContext, ConfigError
from loom.core.connections.aws import AwsClientConfig, AwsInheritance
from loom.core.model.redaction import Secret, reveal_for_driver
from loom.core.stores.profile import SERVER_PROFILE
from loom.etl.runner.config_loader import ETLConfig
from loom.prefect.notify._sns import SnsNotifier
from loom.stores.dynamodb.plugin import DynamoDBStorePlugin
from loom.testing import make
from tests.helpers.aws import ACCOUNT, OTHER_REGION, REGION
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.persistence import build_backend

pytestmark = pytest.mark.timeout(10)

_AWS = {"region": "eu-west-3", "url": "http://localhost:4566", "read_timeout": 9}
_TOPIC = f"arn:aws:sns:{REGION}:{ACCOUNT}:alerts"
_READS_TOKEN = "secrets:\n  token: {ssm: /app/token}\napp:\n  token: ${secrets:token}\n"
_READS_K = "secrets:\n  k: {ssm: /k}\na: ${secrets:k}\n"


def _answer_with_a_parameter(client: MagicMock) -> None:
    client.get_parameter.return_value = {"Parameter": {"Value": "v"}}


class _Built:
    """What loom asked the AWS island for: the service, region and client options of each build."""

    def __init__(self, island: FakeAwsIsland) -> None:
        self.calls = island.regions_built
        self.options = [reveal_for_driver(config.client_options()) for _, config in island.built]


Store = Callable[[dict[str, Any]], _Built]


def _ssm(
    tmp_path: Path, yaml: str, ssm: SsmParameterReader, monkeypatch: pytest.MonkeyPatch
) -> _Built:
    island = FakeAwsIsland(setup=_answer_with_a_parameter).install(monkeypatch)
    path = tmp_path / "config.yaml"
    path.write_text(yaml + _READS_TOKEN, encoding="utf-8")
    reader = AwsSecretReader(ssm=ssm)
    ConfigContext.from_yaml(str(path), secret_reader=reader).section("app", dict)["token"].reveal()
    return _Built(island)


def _inherit(aws: dict[str, Any] | None) -> dict[str, Any]:
    ctx = ConfigContext.from_dict({} if aws is None else {"aws": aws})
    return AwsClientConfig.inherit(ctx, {"read_timeout": 3}, "storage.dynamodb")


class TestAwsSection:
    def test_no_aws_section_adds_nothing(self) -> None:
        assert _inherit(None) == {"read_timeout": 3}

    @pytest.mark.parametrize(
        "key",
        ["aws_access_key_id", "aws_secret_access_key", "credentials", "table", "queues"],
        ids=str,
    )
    def test_aws_refuses_credentials_and_product_keys(self, key: str) -> None:
        with pytest.raises(ConfigError, match=f"'aws' takes no key '{key}'"):
            _inherit({"region": OTHER_REGION, key: "x"})

    def test_aws_names_the_replacement_of_a_retired_key(self) -> None:
        written = {"endpoint_url": "http://localhost:4566"}
        with pytest.raises(ConfigError, match=r"aws\.endpoint_url was removed; use aws\.url"):
            _inherit(written)


class TestDynamoDbAwsInheritance:
    def test_a_dynamodb_store_inherits_aws(self, store: Store) -> None:
        clients = store({"aws": _AWS, "stores": {"default": {"backend": "dynamodb", "table": "t"}}})

        assert clients.calls == [("dynamodb", "eu-west-3")]
        assert clients.options[0]["endpoint_url"] == "http://localhost:4566"
        assert clients.options[0]["config"]["read_timeout"] == 9

    @pytest.mark.parametrize(
        "target",
        [
            pytest.param(AwsClientConfig, id="plain"),
            pytest.param(Required[AwsClientConfig], id="required"),
            pytest.param(NotRequired[AwsClientConfig], id="not-required"),
            pytest.param(ReadOnly[AwsClientConfig], id="read-only"),
            pytest.param(Final[AwsClientConfig], id="final"),
            pytest.param(AwsClientConfig | msgspec.UnsetType, id="unset"),
            pytest.param(Annotated[AwsClientConfig | None, "doc"], id="annotated-optional"),
        ],
    )
    def test_a_field_inherits_through_the_layers_around_its_type(self, target: object) -> None:
        inherited = AwsInheritance(lambda: {"region": OTHER_REGION}).apply(
            target, {"read_timeout": 3}, "x"
        )

        assert inherited == {"region": OTHER_REGION, "read_timeout": 3}

    def test_a_dynamodb_store_overrides_aws_key_by_key(self, store: Store) -> None:
        own = {"backend": "dynamodb", "table": "t", "region": OTHER_REGION, "read_timeout": 3}
        clients = store({"aws": _AWS, "stores": {"default": own}})

        assert clients.calls == [("dynamodb", OTHER_REGION)]
        assert clients.options[0]["endpoint_url"] == "http://localhost:4566"
        assert clients.options[0]["config"]["read_timeout"] == 3

    def test_a_dynamodb_store_without_aws_still_needs_its_region(self) -> None:
        ctx = ConfigContext.from_dict(
            {"stores": {"default": {"backend": "dynamodb", "table": "t"}}}
        )
        backend = DynamoDBStorePlugin()
        with pytest.raises(ConfigError, match="region is required"):
            build_backend(backend, ctx, (), SERVER_PROFILE)

    def test_storage_dynamodb_inherits_aws_key_by_key(self) -> None:
        ctx = ConfigContext.from_dict({"aws": _AWS, "storage": {"dynamodb": {"read_timeout": 3}}})

        dynamodb = make(ETLConfig, context=ctx).parse_sections()[0].dynamodb

        assert dynamodb is not None
        assert (dynamodb.region, dynamodb.url, dynamodb.read_timeout) == (
            "eu-west-3",
            "http://localhost:4566",
            3,
        )

    def test_aws_alone_enables_no_dynamodb_source(self) -> None:
        ctx = ConfigContext.from_dict({"aws": _AWS, "storage": {}})

        assert make(ETLConfig, context=ctx).parse_sections()[0].dynamodb is None


class TestReadersReadAws:
    def test_the_ssm_reader_reads_aws_as_written(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        yaml = "aws:\n  region: eu-west-3\n  url: http://localhost:4566\n"

        clients = _ssm(tmp_path, yaml, SsmParameterReader(), monkeypatch)

        assert clients.calls == [("ssm", "eu-west-3")]
        assert clients.options[0]["endpoint_url"] == "http://localhost:4566"

    def test_the_reader_region_overrides_aws(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        clients = _ssm(
            tmp_path, "aws:\n  region: eu-west-3\n", SsmParameterReader(OTHER_REGION), monkeypatch
        )

        assert clients.calls == [("ssm", OTHER_REGION)]

    def test_without_aws_the_reader_lets_boto3_pick_the_region(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        clients = _ssm(tmp_path, "", SsmParameterReader(), monkeypatch)

        assert clients.calls == [("ssm", None)]
        assert "endpoint_url" not in clients.options[0]

    @pytest.mark.parametrize("key", ["region", "read_timeout"], ids=str)
    def test_the_reader_refuses_a_placeholder_in_aws(
        self, tmp_path: Path, key: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        yaml = f"aws:\n  {key}: ${{oc.env:AWS_X}}\n"
        with pytest.raises(ConfigError, match=rf"aws\.{key} is a placeholder"):
            _ssm(tmp_path, yaml, SsmParameterReader(), monkeypatch)

    def test_a_secret_read_twice_is_fetched_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        island = FakeAwsIsland(setup=_answer_with_a_parameter).install(monkeypatch)
        path = tmp_path / "config.yaml"
        path.write_text(_READS_K + "b: ${secrets:k}\n", encoding="utf-8")
        ctx = ConfigContext.from_yaml(str(path), secret_reader=AwsSecretReader())
        ctx.section("a", Secret[str]).reveal()
        ctx.section("b", Secret[str]).reveal()

        island.created[0].get_parameter.assert_called_once()

    def test_a_secret_revealed_by_two_contexts_of_one_load_is_fetched_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        island = FakeAwsIsland(setup=_answer_with_a_parameter).install(monkeypatch)
        path = tmp_path / "config.yaml"
        path.write_text(_READS_K, encoding="utf-8")
        ctx = ConfigContext.from_yaml(str(path), secret_reader=AwsSecretReader())
        served = ctx.serving(None)

        assert ctx.section("a", Secret[str]).reveal() == served.section("a", Secret[str]).reveal()
        island.created[0].get_parameter.assert_called_once()

    def test_the_sns_topic_region_overrides_aws(self, island: FakeAwsIsland) -> None:
        SnsNotifier(topic_arn=_TOPIC, aws=_AWS)
        clients = _Built(island)

        assert clients.calls == [("sns", REGION)]
        assert clients.options[0]["endpoint_url"] == "http://localhost:4566"

    def test_one_reader_builds_a_client_per_configuration(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        reader = AwsSecretReader()
        first = tmp_path / "first.yaml"
        second = tmp_path / "second.yaml"
        first.write_text(f"aws:\n  region: {OTHER_REGION}\n{_READS_K}", encoding="utf-8")
        second.write_text(
            f"aws:\n  region: {REGION}\n  url: http://localhost:4566\n{_READS_K}",
            encoding="utf-8",
        )
        island = FakeAwsIsland(setup=_answer_with_a_parameter).install(monkeypatch)
        for path in (first, second):
            ConfigContext.from_yaml(str(path), secret_reader=reader).section(
                "a", Secret[str]
            ).reveal()
        clients = _Built(island)

        assert clients.calls == [("ssm", OTHER_REGION), ("ssm", REGION)]
        assert "endpoint_url" not in clients.options[0]
        assert clients.options[1]["endpoint_url"] == "http://localhost:4566"
