"""scripts/smoke_mcp.py: the check CI runs on the installed wheels."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

SCRIPT = Path(__file__).parents[1] / "scripts" / "smoke_mcp.py"
SEVEN_TOOLS = [
    "info",
    "check",
    "explain_check",
    "docs_search",
    "upgrade_notes",
    "api_search",
    "api_get",
]


@pytest.fixture(scope="module")
def smoke() -> ModuleType:
    spec = importlib.util.spec_from_file_location("smoke_mcp", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestFailure:
    def test_the_seven_tools_of_the_installed_version_pass(self, smoke: ModuleType) -> None:
        assert smoke.failure_of(SEVEN_TOOLS, {"version_mismatch": False}) is None

    def test_a_missing_tool_fails(self, smoke: ModuleType) -> None:
        failure = smoke.failure_of(SEVEN_TOOLS[:-1], {"version_mismatch": False})

        assert failure is not None and failure.startswith("expected the tools info, check")

    @pytest.mark.parametrize("info", [{"version_mismatch": True}, {}], ids=["mismatch", "no-info"])
    def test_an_index_of_another_version_fails(
        self, smoke: ModuleType, info: dict[str, bool]
    ) -> None:
        assert smoke.failure_of(SEVEN_TOOLS, info) == (
            "the packaged index describes another loom-kernel version"
        )


def test_it_lists_the_tools_the_installed_server_serves(tmp_path: Path) -> None:
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPT)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )

    assert f"tools: {', '.join(SEVEN_TOOLS)}\n" in result.stdout, result.stderr
