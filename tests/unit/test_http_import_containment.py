"""``loom.http.asgi`` imports no web framework; the agent transport no FastAPI through it."""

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

module, blocked = sys.argv[1], set(sys.argv[2].split(","))
attempts = []


class Blocker:
    def find_spec(self, name, path=None, target=None):
        if name.split(".")[0] in blocked:
            attempts.append(name)
            raise ImportError(f"{name} is blocked")
        return None


sys.meta_path.insert(0, Blocker())
importlib.import_module(module)
print(",".join(attempts))
"""


class TestHttpImportContainment:
    @pytest.mark.parametrize(
        ("module", "blocked"),
        [("loom.http.asgi", "fastapi,starlette"), ("loom.ai._transport", "fastapi")],
        ids=["http-asgi", "ai-transport"],
    )
    def test_the_module_imports_without_attempting_a_blocked_framework(
        self, module: str, blocked: str
    ) -> None:
        """Every attempt is recorded before it is refused, so a swallowed one still counts."""
        result = subprocess.run(
            [sys.executable, "-c", _IMPORT_WITH_BLOCKED_FRAMEWORKS, module, blocked],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": str(_SRC)},
        )

        assert (result.returncode, result.stdout.strip()) == (0, ""), result.stderr
