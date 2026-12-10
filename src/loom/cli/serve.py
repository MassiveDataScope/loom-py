"""``loom serve``: start the HTTP application of a configuration directory.

The command owns six options. Every other server option belongs to uvicorn
itself: run ``uvicorn --factory loom.http.fastapi.app:create_app`` to set
them.
"""

from __future__ import annotations

from contextlib import ExitStack
from pathlib import Path
from typing import Annotated, Final

import typer

from loom.cli.check import EnvOption
from loom.core.config.errors import ConfigError
from loom.core.environment import scoped_loom_variable
from loom.core.environment_variables import CONFIG_DIR_VARIABLE, ENVIRONMENT_VARIABLE

APPLICATION_FACTORY: Final = "loom.http.fastapi.app:create_app"
INSTALL_HINT: Final = 'loom serve needs the rest extra: pip install "loom-kernel[rest]"'

ConfigDirArgument = Annotated[
    Path | None,
    typer.Argument(
        exists=True,
        file_okay=False,
        help="Configuration directory (base.yaml plus the overlay); "
        "defaults to LOOM_CONFIG_DIR, else ./config.",
    ),
]


def serve(
    config_dir: ConfigDirArgument = None,
    env: EnvOption = None,
    host: Annotated[str, typer.Option(help="Interface to bind.")] = "127.0.0.1",
    port: Annotated[int, typer.Option(help="Port to bind.")] = 8000,
    workers: Annotated[
        int,
        typer.Option(
            help="Worker processes. With more than one, the supervising process logs "
            "nothing below WARNING, so the line with the bound address is not shown, and "
            "a configuration that fails to load makes it respawn the workers forever."
        ),
    ] = 1,
    reload: Annotated[
        bool,
        typer.Option(
            help="Restart on source changes, for development. The supervising process logs "
            "nothing below WARNING, so the line with the bound address is not shown, and "
            "a configuration that fails to load makes it hang instead of exiting."
        ),
    ] = False,
) -> None:
    """Serve the application of the configuration over HTTP, logging in loom's format.

    The configuration directory and the environment are exported as
    ``LOOM_CONFIG_DIR`` and ``LOOM_ENV`` while the server runs, so that every
    worker reads them.
    """
    try:
        import uvicorn
    except ModuleNotFoundError as exc:
        if exc.name != "uvicorn":
            raise
        typer.echo(INSTALL_HINT, err=True)
        raise typer.Exit(1) from exc
    exported = {CONFIG_DIR_VARIABLE: config_dir, ENVIRONMENT_VARIABLE: env}
    try:
        with ExitStack() as scope:
            for name, value in exported.items():
                if value is not None:
                    scope.enter_context(scoped_loom_variable(name, str(value)))
            uvicorn.run(
                APPLICATION_FACTORY,
                factory=True,
                host=host,
                port=port,
                workers=workers,
                reload=reload,
                log_config=None,
            )
    except ConfigError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
