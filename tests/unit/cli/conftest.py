"""Fixtures of the command-line tests: the process variables and the server of ``loom serve``."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import uvicorn
from omegaconf import OmegaConf

from loom.core.environment_variables import CONFIG_DIR_VARIABLE, ENVIRONMENT_VARIABLE


@pytest.fixture
def auth_canary() -> str:
    """Return a literal that must stay inside the written auth configuration."""
    return "manifest-auth-canary-6bdc290e4f1c"


@pytest.fixture
def literal_auth_config(project: Callable[[], Path], auth_section: str, auth_canary: str) -> Path:
    """Write a deployment with a literal JWT key and every check enabled."""
    path = project()
    config = OmegaConf.load(path)
    del config["checks"]
    del config["stores"]["settings"]["cursors"]
    jwt = OmegaConf.select(config, f"{auth_section}.jwt")
    del jwt["secret_path"]
    jwt["secret"] = auth_canary
    OmegaConf.save(config, path)
    return path


class RecordingServer:
    """Stands for ``uvicorn.run``: records the call, and the variables it would see."""

    def __init__(self) -> None:
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
        self.seen_variables: dict[str, str | None] = {}
        self.raises: Exception | None = None

    def __call__(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append((args, kwargs))
        self.seen_variables = {
            name: os.environ.get(name) for name in (CONFIG_DIR_VARIABLE, ENVIRONMENT_VARIABLE)
        }
        if self.raises is not None:
            raise self.raises


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> RecordingServer:
    """Replace the uvicorn entry point; the variables ``loom serve`` exports are undone after."""
    for name in (CONFIG_DIR_VARIABLE, ENVIRONMENT_VARIABLE):
        monkeypatch.delenv(name, raising=False)
    recording = RecordingServer()
    monkeypatch.setattr(uvicorn, "run", recording)
    return recording


@pytest.fixture
def without_uvicorn(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make ``import uvicorn`` fail as it does when the rest extra is not installed."""
    monkeypatch.setitem(sys.modules, "uvicorn", None)


@pytest.fixture
def uvicorn_missing_a_dependency(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    """Make ``import uvicorn`` fail on a module of its own, as a broken install does.

    Returns:
        The name of the missing module.
    """
    missing = "uvicorn_dependency_not_installed"
    (tmp_path / "uvicorn").mkdir()
    (tmp_path / "uvicorn" / "__init__.py").write_text(f"import {missing}\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, "uvicorn")
    return missing
