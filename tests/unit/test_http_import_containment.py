"""The neutral modules import no web framework: HTTP values, REST declarations, Celery."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

_SRC = Path(__file__).resolve().parents[2] / "src"

_IMPORT_WITH_BLOCKED_FRAMEWORKS = """
import importlib
import sys

modules, blocked = sys.argv[1].split(","), set(sys.argv[2].split(","))
attempts = []


class Blocker:
    def find_spec(self, name, path=None, target=None):
        if name.split(".")[0] in blocked:
            attempts.append(name)
            raise ImportError(f"{name} is blocked")
        return None


sys.meta_path.insert(0, Blocker())
for module in modules:
    importlib.import_module(module)
print(",".join(attempts))
"""


def _celery_modules() -> list[str]:
    """Name every ``loom.celery`` module from the files, so none is imported to be found."""
    root = _SRC / "loom" / "celery"
    return sorted(
        ".".join(path.relative_to(_SRC).with_suffix("").parts).removesuffix(".__init__")
        for path in root.rglob("*.py")
    )


class TestHttpImportContainment:
    @pytest.mark.parametrize(
        ("modules", "blocked"),
        [
            (["loom.http.asgi"], "fastapi,starlette"),
            (["loom.ai._transport"], "fastapi"),
            (["loom.rest", "loom.rest.errors"], "fastapi,starlette,pydantic"),
            (_celery_modules(), "fastapi,starlette,pydantic"),
        ],
        ids=["http-asgi", "ai-transport", "rest", "celery"],
    )
    def test_the_modules_import_without_attempting_a_blocked_framework(
        self, modules: list[str], blocked: str
    ) -> None:
        """Every attempt is recorded before it is refused, so a swallowed one still counts."""
        result = subprocess.run(
            [sys.executable, "-c", _IMPORT_WITH_BLOCKED_FRAMEWORKS, ",".join(modules), blocked],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": str(_SRC)},
        )

        assert (result.returncode, result.stdout.strip()) == (0, ""), result.stderr
