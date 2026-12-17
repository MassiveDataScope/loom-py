"""Shared fixtures for config tests."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from omegaconf import OmegaConf

from loom.core.config import ConfigContext
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.dynamodb.plugin import DynamoDBStorePlugin
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.call_counts import CallCounter
from tests.helpers.persistence import build_backend
from tests.unit.core.config.doubles import DEPLOYED_DOCUMENT, YamlTree

if TYPE_CHECKING:
    from tests.unit.core.config.test_aws_section import _Built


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
    yaml_tree({"app.yaml": "token: ${secrets:k}\n"})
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
