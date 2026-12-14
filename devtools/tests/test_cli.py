"""``loom devtools``: the commands loom-devtools adds to ``loom`` through its entry point."""

from __future__ import annotations

import subprocess
import sys

import pytest
from typer.testing import CliRunner

from loom_devtools.cli import app

runner = CliRunner()


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, *args], capture_output=True, text=True, check=False, timeout=60
    )


class TestDevtoolsCommand:
    def test_loom_lists_devtools_through_the_entry_point(self) -> None:
        result = _run("-m", "loom.cli", "devtools", "--help")

        assert result.returncode == 0, result.stderr
        assert "mcp" in result.stdout
        assert "install" in result.stdout

    @pytest.mark.parametrize("command", ["mcp", "install"])
    def test_a_command_still_to_come_says_so_and_fails(self, command: str) -> None:
        result = runner.invoke(app, [command])

        assert (result.exit_code, result.stderr) == (
            1,
            f"loom devtools {command} is not implemented yet\n",
        )

    def test_importing_the_commands_does_not_import_mcp(self) -> None:
        result = _run(
            "-c",
            "import sys, loom_devtools.cli; "
            "print(sorted(m for m in sys.modules if m == 'mcp' or m.startswith('mcp.')))",
        )

        assert (result.returncode, result.stdout) == (0, "[]\n"), result.stderr

    def test_mcp_is_installed_so_the_import_test_means_something(self) -> None:
        result = _run("-c", "import mcp")

        assert result.returncode == 0, result.stderr
