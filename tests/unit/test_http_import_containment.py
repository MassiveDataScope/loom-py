"""The neutral modules import no web framework: HTTP values, REST declarations, Celery.

Discovering REST declarations also leaves the route compiler unloaded.
"""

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
        if any(name == b or name.startswith(b + ".") for b in blocked):
            attempts.append(name)
            raise ImportError(f"{name} is blocked")
        return None


sys.meta_path.insert(0, Blocker())
for module in modules:
    importlib.import_module(module)
print(",".join(attempts))
"""


_HTTP_MODULES = sorted(
    ".".join(path.relative_to(_SRC).with_suffix("").parts).removesuffix(".__init__")
    for path in (_SRC / "loom" / "http").rglob("*.py")
    if "fastapi" not in path.relative_to(_SRC / "loom" / "http").parts
)
"""Every ``loom.http`` module outside ``fastapi/``, named from the files, none imported."""

_CELERY_MODULES = sorted(
    ".".join(path.relative_to(_SRC).with_suffix("").parts).removesuffix(".__init__")
    for path in (_SRC / "loom" / "celery").rglob("*.py")
)
"""Every ``loom.celery`` module, named from the files so none is imported to be found."""


class TestHttpImportContainment:
    @pytest.mark.parametrize(
        ("modules", "blocked"),
        [
            (_HTTP_MODULES, "fastapi,starlette,pydantic"),
            (["loom.http.fastapi._agents.transport"], "fastapi"),
            (["loom.rest"], "fastapi,starlette,pydantic"),
            (_CELERY_MODULES, "fastapi,starlette,pydantic"),
            (["loom.rest._discovery"], "fastapi,starlette,pydantic,loom.rest._compiler"),
        ],
        ids=["http", "ai-transport", "rest", "celery", "rest-discovery"],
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
