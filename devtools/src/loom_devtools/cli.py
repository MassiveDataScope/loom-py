"""``loom devtools``: the commands loom-devtools adds to ``loom``.

loom imports this module for every ``loom`` command, through the
``loom.cli.commands`` entry point, so it imports nothing heavy at module level:
the MCP SDK and the server load inside the command that serves them.
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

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
def install(
    write: Annotated[
        bool, typer.Option("--write", help="Write the files instead of printing them.")
    ] = False,
    with_skill: Annotated[
        bool,
        typer.Option("--with-skill", help="Also copy the skill to .claude/skills/loom-kernel/."),
    ] = False,
    project_dir: Annotated[
        Path | None,
        typer.Option(
            exists=True,
            file_okay=False,
            help="Project to set up. Defaults to the working directory.",
        ),
    ] = None,
) -> None:
    """Print, or write with --write, the .mcp.json entry and the AGENTS.md block."""
    from loom_devtools.agent_setup import AgentSetup, AgentSetupError

    setup = AgentSetup.from_package(project_dir or Path.cwd())
    try:
        if not write:
            typer.echo(setup.preview(with_skill=with_skill))
            typer.echo("Nothing written: run again with --write to write these files.")
            return
        written = setup.write(with_skill=with_skill)
    except AgentSetupError as exc:
        typer.echo(f"loom devtools install: {exc}", err=True)
        raise typer.Exit(1) from exc
    for file in written:
        typer.echo(f"Wrote {file.path} -> {file.target}" if file.is_link else f"Wrote {file.path}")
