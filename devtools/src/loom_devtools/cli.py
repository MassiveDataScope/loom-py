"""``loom devtools``: the commands loom-devtools adds to ``loom``.

loom imports this module for every ``loom`` command, through the
``loom.cli.commands`` entry point, so it imports nothing heavy at module level:
the MCP SDK and the server load inside the command that serves them.
"""

from __future__ import annotations

from pathlib import Path

import typer

app = typer.Typer(
    help="Development tools for coding agents that write code with loom-kernel.",
    no_args_is_help=True,
)


@app.command("mcp")
def serve_mcp() -> None:
    """Serve the loom-devtools MCP server over stdio, for the project in this directory."""
    from loom_devtools.index.reader import DevtoolsIndexError
    from loom_devtools.server import serve

    try:
        serve(Path.cwd())
    except DevtoolsIndexError as exc:
        typer.echo(f"loom devtools mcp: {exc}", err=True)
        raise typer.Exit(1) from exc


@app.command("install")
def install() -> None:
    """Print the .mcp.json entry and the AGENTS.md block that set up loom-devtools."""
    _refuse_until_implemented("install")


def _refuse_until_implemented(command: str) -> None:
    typer.echo(f"loom devtools {command} is not implemented yet", err=True)
    raise typer.Exit(1)
