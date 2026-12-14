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

from loom.cli.plugins import COMMANDS_GROUP, InstalledCommands
from loom.core.plugins.entrypoints import InstalledEntryPoints
from tests.helpers.installed import LoadedEntryPoint

runner = CliRunner()
SRC = Path(__file__).resolve().parents[3] / "src"


def _plugin_app() -> typer.Typer:
    plugin = typer.Typer()

    @plugin.command("hello")
    def hello() -> None:
        typer.echo("hello from the plugin")

    return plugin


@pytest.fixture
def loom_app() -> typer.Typer:
    """A ``loom`` tree with one command and one group of its own, as the real one has."""
    tree = typer.Typer(no_args_is_help=True)

    @tree.command("check")
    def check() -> None:
        typer.echo("checked")

    tree.add_typer(typer.Typer(), name="schema")
    return tree


@pytest.fixture
def raising_module(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> str:
    """A module whose import raises the exception the test parametrizes, as source.

    Returns:
        The module name.
    """
    name = "loom_cli_plugin_that_raises"
    (tmp_path / f"{name}.py").write_text(f"raise {request.param}\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, name, raising=False)
    return name


class TestInstalledCommands:
    def test_a_valid_plugin_is_a_subcommand(self, loom_app: typer.Typer) -> None:
        installed = InstalledEntryPoints([LoadedEntryPoint("greet", COMMANDS_GROUP, _plugin_app())])
        warnings: list[str] = []

        InstalledCommands(installed).add_to(loom_app, warn=warnings.append)

        result = runner.invoke(loom_app, ["greet", "hello"])
        assert (result.exit_code, result.stdout, warnings) == (0, "hello from the plugin\n", [])

    def test_a_valid_plugin_is_listed_in_the_help(self, loom_app: typer.Typer) -> None:
        installed = InstalledEntryPoints([LoadedEntryPoint("greet", COMMANDS_GROUP, _plugin_app())])

        InstalledCommands(installed).add_to(loom_app, warn=print)

        assert "greet" in runner.invoke(loom_app, ["--help"]).stdout

    def test_a_name_registered_twice_is_skipped_with_a_warning(self, loom_app: typer.Typer) -> None:
        installed = InstalledEntryPoints(
            [
                LoadedEntryPoint("greet", COMMANDS_GROUP, _plugin_app()),
                LoadedEntryPoint("greet", COMMANDS_GROUP, _plugin_app()),
            ]
        )
        warnings: list[str] = []

        InstalledCommands(installed).add_to(loom_app, warn=warnings.append)

        assert runner.invoke(loom_app, ["greet", "hello"]).exit_code == 2
        assert warnings == [
            "loom: the command 'greet' is not available: Entry point 'greet' in group "
            "'loom.cli.commands' is registered by several distributions: "
            "<unknown distribution>, <unknown distribution>."
        ]

    @pytest.mark.parametrize("name", ["check", "schema"], ids=["command", "group"])
    def test_a_name_of_loom_is_refused(self, loom_app: typer.Typer, name: str) -> None:
        installed = InstalledEntryPoints([LoadedEntryPoint(name, COMMANDS_GROUP, _plugin_app())])
        warnings: list[str] = []

        InstalledCommands(installed).add_to(loom_app, warn=warnings.append)

        assert warnings == [
            f"loom: the command {name!r} (typer.main) is not available: "
            "loom has a command with that name"
        ]

    @pytest.mark.parametrize(
        ("raising_module", "reason"),
        [("RuntimeError('the plugin is broken')", "the plugin is broken"), ("SystemExit(3)", "3")],
        ids=["error", "exit"],
        indirect=["raising_module"],
    )
    def test_a_plugin_that_raises_on_import_is_skipped_and_loom_keeps_working(
        self, loom_app: typer.Typer, raising_module: str, reason: str
    ) -> None:
        installed = InstalledEntryPoints(
            [EntryPoint("broken", f"{raising_module}:app", COMMANDS_GROUP)]
        )
        warnings: list[str] = []

        InstalledCommands(installed).add_to(loom_app, warn=warnings.append)

        assert warnings == [
            f"loom: the command 'broken' ({raising_module}) is not available: {reason}"
        ]
        assert runner.invoke(loom_app, ["check"]).stdout == "checked\n"

    def test_a_plugin_missing_a_dependency_names_it(self, loom_app: typer.Typer) -> None:
        installed = InstalledEntryPoints(
            [EntryPoint("absent", "loom_cli_absent_dependency:app", COMMANDS_GROUP)]
        )
        warnings: list[str] = []

        InstalledCommands(installed).add_to(loom_app, warn=warnings.append)

        assert warnings == [
            "loom: the command 'absent' (loom_cli_absent_dependency) is not available: "
            "needs 'loom_cli_absent_dependency', which is not installed"
        ]

    def test_a_plugin_naming_a_missing_loom_module_reports_the_import_error(
        self, loom_app: typer.Typer
    ) -> None:
        installed = InstalledEntryPoints(
            [EntryPoint("absent", "loom.no_such_module:app", COMMANDS_GROUP)]
        )
        warnings: list[str] = []

        InstalledCommands(installed).add_to(loom_app, warn=warnings.append)

        assert warnings == [
            "loom: the command 'absent' (loom.no_such_module) is not available: "
            "No module named 'loom.no_such_module'"
        ]

    def test_a_plugin_that_is_not_a_typer_app_is_skipped(self, loom_app: typer.Typer) -> None:
        installed = InstalledEntryPoints([LoadedEntryPoint("odd", COMMANDS_GROUP, object())])
        warnings: list[str] = []

        InstalledCommands(installed).add_to(loom_app, warn=warnings.append)

        assert warnings == [
            "loom: the command 'odd' (builtins) is not available: "
            "builtins:object is not a typer.Typer"
        ]


class TestDevtoolsMarker:
    @pytest.mark.parametrize("arguments", [[], ["mcp", "--flag"]], ids=["bare", "with-arguments"])
    def test_without_loom_devtools_the_command_says_how_to_install_it(
        self, loom_app: typer.Typer, arguments: list[str]
    ) -> None:
        InstalledCommands(InstalledEntryPoints([])).add_to(loom_app, warn=print)

        result = runner.invoke(loom_app, ["devtools", *arguments])

        assert (result.exit_code, result.stdout) == (1, "")
        assert "uv add --dev loom-devtools" in result.stderr

    def test_an_installed_devtools_replaces_the_marker(self, loom_app: typer.Typer) -> None:
        installed = InstalledEntryPoints(
            [LoadedEntryPoint("devtools", COMMANDS_GROUP, _plugin_app())]
        )

        InstalledCommands(installed).add_to(loom_app, warn=print)

        assert runner.invoke(loom_app, ["devtools", "hello"]).stdout == "hello from the plugin\n"

    def test_a_devtools_that_fails_to_load_shows_its_error_and_no_marker(
        self, loom_app: typer.Typer
    ) -> None:
        installed = InstalledEntryPoints(
            [EntryPoint("devtools", "loom_cli_absent_dependency:app", COMMANDS_GROUP)]
        )
        warnings: list[str] = []

        InstalledCommands(installed).add_to(loom_app, warn=warnings.append)

        result = runner.invoke(loom_app, ["devtools"])
        assert warnings == [
            "loom: the command 'devtools' (loom_cli_absent_dependency) is not available: "
            "needs 'loom_cli_absent_dependency', which is not installed"
        ]
        assert (result.exit_code, "uv add" in result.output) == (2, False)


@pytest.fixture
def installed_plugins(tmp_path: Path) -> Path:
    """A path holding a distribution that registers a working and a broken command.

    Returns:
        The directory to put on the import path.
    """
    (tmp_path / "greet_plugin.py").write_text(
        "import typer\napp = typer.Typer(help='Say hello.')\n"
        "@app.command()\ndef hello() -> None:\n    typer.echo('hello')\n"
    )
    dist_info = tmp_path / "greet_plugin-1.0.dist-info"
    dist_info.mkdir()
    (dist_info / "METADATA").write_text("Metadata-Version: 2.1\nName: greet-plugin\nVersion: 1.0\n")
    (dist_info / "entry_points.txt").write_text(
        "[loom.cli.commands]\ngreet = greet_plugin:app\nbroken = greet_plugin:missing\n"
    )
    return tmp_path


class TestLoomCommand:
    def test_an_installed_plugin_is_listed_and_a_broken_one_is_reported(
        self, installed_plugins: Path
    ) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "loom.cli", "--help"],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": os.pathsep.join([str(installed_plugins), str(SRC)])},
        )

        assert result.returncode == 0, result.stderr
        assert "greet" in result.stdout
        assert result.stderr == (
            "loom: the command 'broken' (greet_plugin, greet-plugin) is not available: "
            "module 'greet_plugin' has no attribute 'missing'\n"
        )
