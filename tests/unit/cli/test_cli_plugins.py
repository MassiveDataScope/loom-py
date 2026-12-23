"""``loom.cli.commands``: the commands other distributions add to ``loom``.

Each entry point of the group names a ``typer.Typer``; its name becomes a
subcommand. A plugin that cannot be used is reported on stderr and leaves the
other commands working.
"""

from __future__ import annotations

import os
import subprocess
import sys
from importlib.metadata import EntryPoint
from pathlib import Path

import pytest
import typer
from typer.testing import CliRunner

from loom.cli.plugins import COMMANDS_GROUP
from loom.core.plugins.entrypoints import InstalledEntryPoints
from tests.helpers.installed import LoadedEntryPoint
from tests.unit.cli.conftest import SRC, AddCommands

runner = CliRunner()


class TestInstalledCommands:
    def test_a_valid_plugin_is_a_subcommand(
        self, loom_app: typer.Typer, plugin_app: typer.Typer, add_commands: AddCommands
    ) -> None:
        installed = InstalledEntryPoints([LoadedEntryPoint("greet", COMMANDS_GROUP, plugin_app)])

        warnings = add_commands(installed)

        result = runner.invoke(loom_app, ["greet", "hello"])
        assert (result.exit_code, result.stdout, warnings) == (0, "hello from the plugin\n", [])

    def test_a_name_registered_twice_is_skipped_with_a_warning(
        self, loom_app: typer.Typer, plugin_app: typer.Typer, add_commands: AddCommands
    ) -> None:
        installed = InstalledEntryPoints(
            [
                LoadedEntryPoint("greet", COMMANDS_GROUP, plugin_app),
                LoadedEntryPoint("greet", COMMANDS_GROUP, plugin_app),
            ]
        )

        warnings = add_commands(installed)

        assert runner.invoke(loom_app, ["greet", "hello"]).exit_code == 2
        assert len(warnings) == 1
        assert warnings[0].startswith("loom: the command 'greet' is not available: ")

    @pytest.mark.parametrize("name", ["check", "schema"], ids=["command", "group"])
    def test_a_name_of_loom_is_refused(
        self, name: str, plugin_app: typer.Typer, add_commands: AddCommands
    ) -> None:
        installed = InstalledEntryPoints([LoadedEntryPoint(name, COMMANDS_GROUP, plugin_app)])

        warnings = add_commands(installed)

        assert warnings == [
            f"loom: the command {name!r} (typer.main:Typer) is not available: "
            "loom has a command with that name"
        ]

    @pytest.mark.parametrize(
        ("raising_module", "reason"),
        [("RuntimeError('the plugin is broken')", "the plugin is broken"), ("SystemExit(3)", "3")],
        ids=["error", "exit"],
        indirect=["raising_module"],
    )
    def test_a_plugin_that_raises_on_import_is_skipped_and_loom_keeps_working(
        self, loom_app: typer.Typer, raising_module: str, reason: str, add_commands: AddCommands
    ) -> None:
        installed = InstalledEntryPoints(
            [EntryPoint("broken", f"{raising_module}:app", COMMANDS_GROUP)]
        )

        warnings = add_commands(installed)

        assert warnings == [
            f"loom: the command 'broken' ({raising_module}:app) is not available: {reason}"
        ]
        assert runner.invoke(loom_app, ["check"]).stdout == "checked\n"

    def test_a_plugin_missing_a_dependency_names_it(self, add_commands: AddCommands) -> None:
        installed = InstalledEntryPoints(
            [EntryPoint("absent", "loom_cli_absent_dependency:app", COMMANDS_GROUP)]
        )

        warnings = add_commands(installed)

        assert warnings == [
            "loom: the command 'absent' (loom_cli_absent_dependency:app) is not available: "
            "needs 'loom_cli_absent_dependency', which is not installed"
        ]

    def test_a_plugin_naming_a_missing_loom_module_reports_the_import_error(
        self, add_commands: AddCommands
    ) -> None:
        installed = InstalledEntryPoints(
            [EntryPoint("absent", "loom.no_such_module:app", COMMANDS_GROUP)]
        )

        warnings = add_commands(installed)

        assert warnings == [
            "loom: the command 'absent' (loom.no_such_module:app) is not available: "
            "No module named 'loom.no_such_module'"
        ]

    def test_a_plugin_that_is_not_a_typer_app_is_skipped(self, add_commands: AddCommands) -> None:
        installed = InstalledEntryPoints([LoadedEntryPoint("odd", COMMANDS_GROUP, object())])

        warnings = add_commands(installed)

        assert warnings == [
            "loom: the command 'odd' (builtins:object) is not available: it is not a typer.Typer"
        ]

    def test_a_plugin_whose_commands_cannot_be_built_is_skipped_and_loom_keeps_working(
        self, loom_app: typer.Typer, unbuildable_app: typer.Typer, add_commands: AddCommands
    ) -> None:
        installed = InstalledEntryPoints([LoadedEntryPoint("odd", COMMANDS_GROUP, unbuildable_app)])

        warnings = add_commands(installed)

        assert warnings == [
            "loom: the command 'odd' (typer.main:Typer) is not available: "
            "name 'Absent' is not defined"
        ]
        assert runner.invoke(loom_app, ["check"]).stdout == "checked\n"

    def test_a_plugin_that_only_builds_as_a_standalone_command_is_skipped(
        self, loom_app: typer.Typer, standalone_app: typer.Typer, add_commands: AddCommands
    ) -> None:
        installed = InstalledEntryPoints([LoadedEntryPoint("odd", COMMANDS_GROUP, standalone_app)])

        warnings = add_commands(installed)

        assert len(warnings) == 1
        assert runner.invoke(loom_app, ["check"]).stdout == "checked\n"

    def test_a_malformed_entry_point_is_skipped_showing_it_as_written(
        self, add_commands: AddCommands
    ) -> None:
        installed = InstalledEntryPoints([EntryPoint("odd", "bad module:app", COMMANDS_GROUP)])

        warnings = add_commands(installed)

        assert len(warnings) == 1
        assert warnings[0].startswith("loom: the command 'odd' (bad module:app) is not available: ")


class TestLoomCommand:
    @staticmethod
    def _run_loom(plugins: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "loom.cli", *arguments],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": os.pathsep.join([str(plugins), str(SRC)])},
        )

    def test_an_installed_plugin_is_listed_and_a_broken_one_is_reported(
        self, installed_plugins: Path
    ) -> None:
        result = self._run_loom(installed_plugins, "--help")

        assert result.returncode == 0, result.stderr
        assert "greet" in result.stdout
        assert result.stderr == (
            "loom: the command 'broken' (greet_plugin:missing, greet-plugin) is not available: "
            "module 'greet_plugin' has no attribute 'missing'\n"
        )

    def test_what_a_plugin_prints_on_import_stays_out_of_stdout(
        self, installed_plugins: Path
    ) -> None:
        plugin = installed_plugins / "greet_plugin.py"
        plugin.write_text(f"print('loading')\n{plugin.read_text()}")

        result = self._run_loom(installed_plugins, "greet", "hello")

        assert (result.returncode, result.stdout) == (0, "hello\n"), result.stderr
        assert "loading" in result.stderr
