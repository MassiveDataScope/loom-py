"""``loom devtools``: the commands loom-devtools adds to ``loom`` through its entry point."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from loom_devtools.agent_setup import AgentSetup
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


class TestInstallCommand:
    def test_without_write_prints_the_preview_and_writes_nothing(self, tmp_path: Path) -> None:
        result = runner.invoke(app, ["install", "--with-skill", "--project-dir", str(tmp_path)])

        assert (result.exit_code, result.stdout, list(tmp_path.iterdir())) == (
            0,
            AgentSetup.from_package(tmp_path).preview(with_skill=True)
            + "\nNothing written: run again with --write to write these files.\n",
            [],
        )

    def test_with_write_lists_the_files_it_wrote(self, tmp_path: Path) -> None:
        result = runner.invoke(
            app, ["install", "--write", "--with-skill", "--project-dir", str(tmp_path)]
        )

        assert (result.exit_code, result.stdout) == (
            0,
            f"Wrote {tmp_path / '.mcp.json'}\n"
            f"Wrote {tmp_path / 'AGENTS.md'}\n"
            f"Wrote {tmp_path / '.claude/skills/loom-kernel/SKILL.md'}\n",
        )

    def test_defaults_to_the_working_directory(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)

        result = runner.invoke(app, ["install", "--write"])

        assert (result.exit_code, sorted(path.name for path in tmp_path.iterdir())) == (
            0,
            [".mcp.json", "AGENTS.md"],
        )

    def test_a_file_it_cannot_update_says_why_and_fails(self, tmp_path: Path) -> None:
        (tmp_path / ".mcp.json").write_text("[]", encoding="utf-8")

        result = runner.invoke(app, ["install", "--write", "--project-dir", str(tmp_path)])

        assert (result.exit_code, result.stderr) == (
            1,
            f"loom devtools install: {tmp_path / '.mcp.json'} is not a JSON object\n",
        )

    def test_refuses_a_project_directory_that_does_not_exist(self, tmp_path: Path) -> None:
        result = runner.invoke(
            app, ["install", "--write", "--project-dir", str(tmp_path / "missing")]
        )

        assert (result.exit_code, (tmp_path / "missing").exists()) == (2, False)

    def test_says_where_a_link_points_when_it_writes_through_it(self, tmp_path: Path) -> None:
        (tmp_path / "CLAUDE.md").write_text("", encoding="utf-8")
        (tmp_path / "AGENTS.md").symlink_to("CLAUDE.md")

        result = runner.invoke(app, ["install", "--write", "--project-dir", str(tmp_path)])

        assert f"Wrote {tmp_path / 'AGENTS.md'} -> {(tmp_path / 'CLAUDE.md').resolve()}\n" in (
            result.stdout
        )

    def test_a_link_out_of_the_project_fails_even_without_write(self, tmp_path: Path) -> None:
        (tmp_path / "project").mkdir()
        (tmp_path / "project/AGENTS.md").symlink_to(tmp_path / "CLAUDE.md")

        result = runner.invoke(app, ["install", "--project-dir", str(tmp_path / "project")])

        assert (result.exit_code, "outside the project" in result.stderr) == (1, True)
