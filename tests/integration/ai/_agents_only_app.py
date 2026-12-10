"""Boot an agents-only application with the SQLAlchemy extra blocked (AC1).

Run by ``test_auto_without_sqlalchemy.py`` in a fresh interpreter, with the
directory to write the application into as its argument: the first
statement installs a ``sys.meta_path`` finder that refuses ``sqlalchemy`` and
every submodule, so any module-level SQLAlchemy import on the ``create_app``
path fails loudly.  Nothing from ``conftest`` is imported: the engine provider
is defined inline so the child's import graph is exactly the one an operator
without the extra would have.

Prints ``AGENTS_ONLY_APP_OK`` and exits 0 on success; prints the traceback and
exits 1 otherwise.
"""

from __future__ import annotations

import sys
from importlib.abc import MetaPathFinder
from importlib.machinery import ModuleSpec
from types import ModuleType


class _BlockSqlAlchemy(MetaPathFinder):
    """Refuse ``sqlalchemy`` and ``sqlalchemy.*`` before any other finder runs."""

    def find_spec(
        self,
        fullname: str,
        path: object = None,
        target: ModuleType | None = None,
    ) -> ModuleSpec | None:
        if fullname == "sqlalchemy" or fullname.startswith("sqlalchemy."):
            raise ModuleNotFoundError(f"blocked for this test: {fullname}")
        return None


sys.meta_path.insert(0, _BlockSqlAlchemy())

# The finder above must be installed before any loom import.
# ruff: noqa: E402
import traceback
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Any

import yaml

import loom.http.fastapi.app  # noqa: F401
from loom.composition import create_app
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.http.fastapi.runtime import FastAPIRuntime

SENTINEL = "AGENTS_ONLY_APP_OK"
_ENGINE_NAME = "agentsonly-fake"
_AGENT = "minimal-agent"
_GROUP = "loom.ai.engines"

_AGENT_SPEC: dict[str, Any] = {
    "spec_version": 1,
    "name": _AGENT,
    "description": "Answers plain product questions and returns a short summary.",
    "instructions": "Answer the user question using only the conversation.",
    "output": {
        "kind": "json_schema",
        "schema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["answer"],
            "properties": {"answer": {"type": "string", "description": "Short answer."}},
        },
    },
}


class _UnbuiltEngine:
    """Placeholder engine.

    ``create_app`` compiles the plans but never enters the app lifespan, which
    is where ``AgentHost`` builds engines, so nothing here is instantiated.
    """

    def __init__(self) -> None:
        raise AssertionError("no engine is built while create_app only compiles")


class _EngineProvider:
    """Smallest provider ``AiConfig.resolve_engine_plugin`` accepts."""

    LOOM_AI_ENGINE_API = 2

    def create_engine(self, plan: object, *, deps: object, container: object) -> _UnbuiltEngine:
        del plan, deps, container
        return _UnbuiltEngine()

    def supported_capability_kinds(self) -> frozenset[str]:
        return frozenset({"usecase"})


ENGINE = EntryPoint(_ENGINE_NAME, f"{__name__}:_EngineProvider", _GROUP)


def _write_project(root: Path) -> str:
    """Write the ``agentsonly`` package, one agent artifact and the YAML config."""
    package = root / "agentsonly"
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    agents = root / "agents"
    agents.mkdir()
    (agents / f"{_AGENT}.yaml").write_text(yaml.safe_dump(_AGENT_SPEC), encoding="utf-8")
    config: dict[str, Any] = {
        "app": {
            "name": "agentsonly-demo",
            "code_path": str(root),
            "packages": ["agentsonly"],
            "agents": ["agents/*.yaml"],
        },
        "stores": {"default": {"backend": "none"}},
        "ai": {
            "engine": _ENGINE_NAME,
            "models": {"default": {"provider": "fake", "model": "fake-model"}},
        },
    }
    config_path = root / "app.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return str(config_path)


def _assert_block_effective() -> None:
    try:
        import loom.stores.sqlalchemy.schema  # noqa: F401
    except ModuleNotFoundError:
        return
    raise RuntimeError("the SQLAlchemy model compiler imported although sqlalchemy is blocked")


def main(root: Path) -> int:
    try:
        config_path = _write_project(root)
        installed = InstalledEntryPoints.read().with_entries(ENGINE)
        app = create_app(config_path, runtime=FastAPIRuntime(), installed=installed)
        if app is None:
            raise RuntimeError("create_app returned no application")
        _assert_block_effective()
    except Exception:
        traceback.print_exc()
        return 1
    print(SENTINEL)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(Path(sys.argv[1])))
