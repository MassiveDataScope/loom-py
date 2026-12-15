"""Shared fixtures for config tests."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from tests.unit.core.config.doubles import YamlTree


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
    return YamlTree(tmp_path)


@pytest.fixture
def cloud_yaml_tree(memfs: Any) -> Callable[[dict[str, str]], None]:
    def write(files: dict[str, str], /) -> None:
        for name, content in files.items():
            memfs.pipe(f"cfg/{name}", content.encode("utf-8"))

    return write
