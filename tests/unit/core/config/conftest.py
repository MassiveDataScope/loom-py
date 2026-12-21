"""Shared fixtures for config tests."""

from __future__ import annotations

import copy
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, cast

import pytest
from omegaconf import OmegaConf

from loom.connections.aws import AwsSecretReader
from loom.core.config import ConfigContext
from loom.core.config.secrets import SecretCatalog
from loom.core.environment import Environment
from loom.core.environment_variables import ENVIRONMENT_VARIABLE
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.dynamodb.plugin import DynamoDBStorePlugin
from tests.helpers.aws import moto_client
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.call_counts import CallCounter
from tests.helpers.deploy_checks import DeployReportFactory
from tests.helpers.persistence import build_backend
from tests.unit.core.config.doubles import DEPLOYED_DOCUMENT, RecordingFileSystem, YamlTree

if TYPE_CHECKING:
    from tests.unit.core.config.test_aws_section import _Built


class ShopConfig(Protocol):
    def __call__(self, **sections: Any) -> ConfigContext: ...


class CatalogOf(Protocol):
    def __call__(self, secrets: dict[str, Any], **sections: Any) -> SecretCatalog: ...


class ShopFile(Protocol):
    def __call__(self, key: str, text: str) -> str: ...


class SecretFindings:
    """The messages of one check over a configuration, in the environment given."""

    def __init__(self, deploy_report: DeployReportFactory) -> None:
        self._deploy_report = deploy_report

    def of(
        self,
        check_id: str,
        document: dict[str, Any],
        environment: Environment = Environment.PRODUCTION,
    ) -> list[str]:
        report = self._deploy_report(ConfigContext.from_dict(document), environment=environment)
        return [result.message for result in report.results if result.id == check_id]


@pytest.fixture
def findings(deploy_report: DeployReportFactory) -> SecretFindings:
    return SecretFindings(deploy_report)


@pytest.fixture(autouse=True)
def _isolate_builtin_resolvers(clear_builtin_resolvers: None) -> None:
    """Unregister ``secrets`` and ``ssm`` around every config test."""


@pytest.fixture
def my_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MY_ENV", "super-secret")


@pytest.fixture
def malformed_placeholder_config(tmp_path: Path) -> Path:
    config = tmp_path / "malformed.yaml"
    config.write_text("secret: head-${TAILCANARY\n", encoding="utf-8")
    return config


@pytest.fixture
def cloud_malformed_placeholder_config(malformed_placeholder_config: Path, memfs: Any) -> str:
    memfs.pipe("malformed.yaml", malformed_placeholder_config.read_bytes())
    return "memory://malformed.yaml"


@pytest.fixture
def cloud_including_config(cloud_malformed_placeholder_config: str, tmp_path: Path) -> Path:
    parent = tmp_path / "parent.yaml"
    parent.write_text(f"includes: ['{cloud_malformed_placeholder_config}']\n", encoding="utf-8")
    return parent


@pytest.fixture
def cloud_invalid_utf8_config(memfs: Any) -> str:
    memfs.pipe("invalid.yaml", b"secret: \xffCLOUDCANARY\n")
    return "memory://invalid.yaml"


@pytest.fixture
def yaml_tree(tmp_path: Path) -> YamlTree:
    return YamlTree(tmp_path.resolve())


@pytest.fixture
def secrets_yaml(yaml_tree: YamlTree) -> str:
    yaml_tree({"app.yaml": "secrets:\n  k: {ssm: /k}\ntoken: ${secrets:k}\n"})
    return yaml_tree.path("app.yaml")


@pytest.fixture
def plain_yaml(yaml_tree: YamlTree) -> str:
    yaml_tree({"plain.yaml": "app:\n  name: demo\n"})
    return yaml_tree.path("plain.yaml")


@pytest.fixture
def diamond_files() -> dict[str, str]:
    include_common = "includes: [../common.yaml]\n"
    return {
        "common.yaml": "things:\n  items:\n    alpha: {size: 1}\n",
        "tables/orders.yaml": include_common + "things:\n  items:\n    beta: {size: 2}\n",
        "tables/customers.yaml": include_common + "things:\n  items:\n    gamma: {size: 3}\n",
        "root.yaml": "includes: [tables/*.yaml]\n",
    }


@pytest.fixture(params=("local", "cloud"), ids=("local", "cloud"))
def diamond_reads(
    request: pytest.FixtureRequest, yaml_tree: YamlTree, diamond_files: dict[str, str]
) -> tuple[str, str, CallCounter]:
    if request.param == "local":
        yaml_tree(diamond_files)
        return (
            yaml_tree.path("root.yaml"),
            yaml_tree.path("common.yaml"),
            CallCounter(OmegaConf.load.__code__, argument="file_"),
        )

    memfs = request.getfixturevalue("memfs")
    for name, content in diamond_files.items():
        memfs.pipe(f"cfg/{name}", content.encode("utf-8"))
    return (
        "memory://cfg/root.yaml",
        "/cfg/common.yaml",
        CallCounter(memfs.open.__code__, argument="path"),
    )


@pytest.fixture
def store(island: FakeAwsIsland) -> Callable[[dict[str, Any]], _Built]:
    """Build the dynamodb store of a configuration and report what it asked the island for."""

    from tests.unit.core.config.test_aws_section import _Built

    def build(config: dict[str, Any]) -> _Built:
        build_backend(DynamoDBStorePlugin(), ConfigContext.from_dict(config), (), SERVER_PROFILE)
        return _Built(island)

    return build


@pytest.fixture
def config_file(yaml_tree: YamlTree) -> str:
    return yaml_tree.document({"app": {"name": "base", "restTitle": "Base", "workers": 2}})


@pytest.fixture
def deployed_file(yaml_tree: YamlTree) -> str:
    return yaml_tree.document(DEPLOYED_DOCUMENT)


SHOP_SECRETS: dict[str, Any] = {
    "secrets": {
        "payment_api_key": {"ssm": "/shop/storefront/payment-api-key"},
        "payment_url": {"secretsmanager": "/shop/storefront/payment-url"},
        "mail_token": {"value": "local-mail-token"},
    },
    "payments": {
        "api_key": "${secrets:payment_api_key}",
        "url": "${secrets:payment_url}",
        "timeout_s": 5,
    },
    "services": {
        "storefront": {"secrets": ["payment_api_key", "payment_url"]},
        "orders": {},
    },
}
"""The secrets of the shop, read by ``payments``, which only ``storefront`` lists."""


@pytest.fixture
def secret_island(mocked_aws: None, monkeypatch: pytest.MonkeyPatch) -> FakeAwsIsland:
    """moto's SSM and Secrets Manager holding the shop's secrets, each client built recorded."""
    del mocked_aws
    moto_client("ssm").put_parameter(
        Name="/shop/storefront/payment-api-key", Value="fetched-key", Type="SecureString"
    )
    moto_client("secretsmanager").create_secret(
        Name="/shop/storefront/payment-url", SecretString="https://pay.example/v1"
    )
    island = FakeAwsIsland(make_client=lambda service, _config: moto_client(service))
    return island.install(monkeypatch)


@pytest.fixture
def shop_config(yaml_tree: YamlTree, secret_island: FakeAwsIsland) -> ShopConfig:
    """Load the shop's secrets, merged with the edits of the test, with loom's AWS reader."""
    del secret_island

    def load(**sections: Any) -> ConfigContext:
        document = {**SHOP_SECRETS, **sections}
        return ConfigContext.from_yaml(
            yaml_tree.document(document), secret_reader=AwsSecretReader()
        )

    return load


@pytest.fixture
def catalog_of() -> CatalogOf:
    """Read the secrets a configuration declares, next to the other sections given."""

    def read(secrets: dict[str, Any], **sections: Any) -> SecretCatalog:
        return ConfigContext.from_dict({"secrets": secrets, **sections}).secrets

    return read


@pytest.fixture
def shop_file(yaml_tree: YamlTree, secret_island: FakeAwsIsland) -> ShopFile:
    """Write the shop's secrets with *text* at the dotted *key*; ``includes`` lists it alone."""
    del secret_island
    yaml_tree({"shared.yaml": "shared: {}\n"})

    def write(key: str, text: str) -> str:
        document = copy.deepcopy(SHOP_SECRETS)
        *parents, leaf = key.split(".")
        node = document
        for part in parents:
            node = node.setdefault(part, {})
        node[leaf] = [text] if key == "includes" else text
        return yaml_tree.document(document)

    return write


@pytest.fixture
def include_dir(monkeypatch: pytest.MonkeyPatch) -> None:
    """Point ``${oc.env:LOOM_TEST_INCLUDE_DIR}`` at the directory ``SENTINEL``."""
    monkeypatch.setenv("LOOM_TEST_INCLUDE_DIR", "SENTINEL")


@pytest.fixture
def recording_files() -> Iterator[RecordingFileSystem]:
    """``memory://`` files, each one read listed in ``opened``; none read yet."""
    import fsspec
    from fsspec.implementations.memory import MemoryFileSystem

    fsspec.register_implementation("memory", RecordingFileSystem, clobber=True)
    RecordingFileSystem.opened.clear()
    yield RecordingFileSystem(skip_instance_cache=True)
    fsspec.register_implementation("memory", MemoryFileSystem, clobber=True)


@pytest.fixture(params=[Environment.PRODUCTION, Environment.DEVELOPMENT], ids=str)
def deployed_environment(request: pytest.FixtureRequest) -> Environment:
    """A deployed environment, given to the configuration explicitly."""
    return cast("Environment", request.param)


@pytest.fixture(params=[Environment.LOCAL, Environment.TEST], ids=str)
def local_environment(request: pytest.FixtureRequest) -> Environment:
    """An environment that is not deployed, given to the configuration explicitly."""
    return cast("Environment", request.param)


@pytest.fixture
def local_process(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the test in a process whose ``LOOM_ENV`` is ``local``."""
    monkeypatch.setenv(ENVIRONMENT_VARIABLE, Environment.LOCAL.value)


@pytest.fixture
def unset_process(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the test in a process with no ``LOOM_ENV``, which loom reads as production."""
    monkeypatch.delenv(ENVIRONMENT_VARIABLE, raising=False)
