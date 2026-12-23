"""The ``loom`` command line, installed with the ``cli`` extra."""

from __future__ import annotations

import functools
import sys

from loom.core.plugins.entrypoints import InstalledEntryPoints

CLI_DEPENDENCIES = frozenset({"typer", "yaml"})
INSTALL_HINT = 'the loom command needs the cli extra: pip install "loom-kernel[cli]"'


def main() -> None:
    """Entry point of the ``loom`` script, with the commands installed distributions add.

    Without the ``cli`` extra it prints how to install it.
    """
    try:
        from loom.cli.app import app
        from loom.cli.plugins import InstalledCommands
    except ModuleNotFoundError as exc:
        if exc.name not in CLI_DEPENDENCIES:
            raise
        print(INSTALL_HINT, file=sys.stderr)
        raise SystemExit(1) from exc
    InstalledCommands(InstalledEntryPoints.read()).add_to(
        app, warn=functools.partial(print, file=sys.stderr)
    )
    app()
