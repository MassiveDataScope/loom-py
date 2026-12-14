"""Commands other distributions add to ``loom`` through the ``loom.cli.commands`` group.

Each entry point of the group names a ``typer.Typer``; its name becomes a
subcommand of ``loom``. A plugin that cannot be used is reported through a
callback and skipped, so it never breaks loom's own commands.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from importlib.metadata import EntryPoint
from typing import Final

import typer
from typer.main import get_command_name

from loom.core.plugins.entrypoints import (
    DuplicateEntryPointError,
    InstalledEntryPoints,
    MissingDependency,
)

COMMANDS_GROUP: Final = "loom.cli.commands"
DEVTOOLS: Final = "devtools"
DEVTOOLS_INSTALL_HINT: Final = (
    "loom devtools needs the loom-devtools package: uv add --dev loom-devtools"
)


class _UnusableCommandError(Exception):
    """A plugin command that cannot be added; the message says which and why."""

    def __init__(self, name: str, reason: str, entry: EntryPoint | None = None) -> None:
        owner = "" if entry is None else f" ({self._source_of(entry)})"
        super().__init__(f"loom: the command {name!r}{owner} is not available: {reason}")

    @staticmethod
    def _source_of(entry: EntryPoint) -> str:
        dist = entry.dist
        return entry.module if dist is None else f"{entry.module}, {dist.name}"


@dataclass(frozen=True)
class InstalledCommands:
    """The ``loom.cli.commands`` entry points of a set of installed distributions.

    Args:
        installed: The entry points to read the group from.
    """

    installed: InstalledEntryPoints

    def add_to(self, app: typer.Typer, *, warn: Callable[[str], None]) -> None:
        """Add every usable plugin to *app* and, without a ``devtools`` one, the marker.

        Args:
            app: The command tree; the names it already has are refused.
            warn: Receives one message per plugin skipped.
        """
        reserved = _names_of(app)
        names = self.installed.names(COMMANDS_GROUP)
        for name in names:
            try:
                command = self._command(name, reserved)
            except _UnusableCommandError as error:
                warn(str(error))
                continue
            app.add_typer(command, name=name)
        if DEVTOOLS not in names:
            app.command(
                DEVTOOLS,
                help="Needs the loom-devtools package.",
                context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
            )(_devtools_marker)

    def _command(self, name: str, reserved: frozenset[str]) -> typer.Typer:
        try:
            entry = self.installed.select(COMMANDS_GROUP, name, on_duplicate="error")
        except DuplicateEntryPointError as error:
            raise _UnusableCommandError(name, str(error)) from error
        assert entry is not None
        if name in reserved:
            raise _UnusableCommandError(name, "loom has a command with that name", entry)
        loaded = _load(entry)
        if not isinstance(loaded, typer.Typer):
            raise _UnusableCommandError(name, f"{entry.value} is not a typer.Typer", entry)
        return loaded


def _load(entry: EntryPoint) -> object:
    """Import what *entry* names; any failure of third-party code is an unusable command."""
    try:
        return entry.load()
    except ModuleNotFoundError as exc:
        missing = MissingDependency.from_import_error(exc, entry)
        reason = str(exc) if missing is None else missing.describe()
        raise _UnusableCommandError(entry.name, reason, entry) from exc
    except (Exception, SystemExit) as exc:
        raise _UnusableCommandError(entry.name, str(exc), entry) from exc


def _names_of(app: typer.Typer) -> frozenset[str]:
    """The command and group names *app* already has, as typer names them."""
    commands = {
        info.name or get_command_name(info.callback.__name__)
        for info in app.registered_commands
        if info.callback is not None
    }
    groups = {info.name for info in app.registered_groups if info.name}
    return frozenset(commands | groups)


def _devtools_marker() -> None:
    """Stand for ``loom devtools`` while loom-devtools is not installed."""
    typer.echo(DEVTOOLS_INSTALL_HINT, err=True)
    raise typer.Exit(1)
