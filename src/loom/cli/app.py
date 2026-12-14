"""The ``loom`` command tree, with the commands installed distributions add to it."""

from __future__ import annotations

import typer

from loom.cli.check import check
from loom.cli.deploy import deploy_app
from loom.cli.plugins import InstalledCommands
from loom.cli.schema import schema_app
from loom.cli.serve import serve
from loom.core.plugins.entrypoints import InstalledEntryPoints

app = typer.Typer(no_args_is_help=True, help="Operate a loom application.")
app.add_typer(schema_app, name="schema")
app.add_typer(deploy_app, name="deploy")
app.command("check")(check)
app.command("serve")(serve)
InstalledCommands(InstalledEntryPoints.read()).add_to(
    app, warn=lambda message: typer.echo(message, err=True)
)
