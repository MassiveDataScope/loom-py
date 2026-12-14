"""``loom devtools``: the commands loom-devtools adds to ``loom`` through its entry point."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from loom_devtools.cli import app
from loom_devtools.index.reader import IndexSchemaError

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

    def test_a_command_still_to_come_says_so_and_fails(self) -> None:
        result = runner.invoke(app, ["install"])

        assert (result.exit_code, result.stderr) == (
            1,
            "loom devtools install is not implemented yet\n",
        )

    def test_mcp_without_a_readable_index_says_why_and_fails(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def serve_without_index(workdir: Path) -> None:
            raise IndexSchemaError("the index has schema version 0")

        monkeypatch.setattr("loom_devtools.server.serve", serve_without_index)

        result = runner.invoke(app, ["mcp"])

        assert (result.exit_code, result.stderr) == (
            1,
            "loom devtools mcp: the index has schema version 0\n",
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
