"""Shared fixtures for config tests."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from loom.core.checks import CheckResult
from loom.core.config.checks import INSECURE_EXPORTER_CHECK
from loom.testing import make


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
def insecure_exporter_warning() -> CheckResult:
    return make(
        CheckResult,
        id=INSECURE_EXPORTER_CHECK,
        message="the OTLP exporter is set insecure for an endpoint that is not local.",
        hint="write observability.otel.config.insecure: false, or export to a local collector.",
    )
