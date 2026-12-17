"""``loom serve``: start the HTTP application of a configuration directory.

The command owns six options. Every other server option belongs to uvicorn
itself: run ``uvicorn --lifespan on --factory loom.http.fastapi.app:create_app``
to set them.
"""

from __future__ import annotations

from contextlib import ExitStack
from pathlib import Path
from typing import Annotated, Final

import typer

from loom.cli.check import EnvOption
from loom.connections.resolvers import with_built_in_resolvers
from loom.core.config.application import LoadedConfig
from loom.core.config.errors import ConfigError
from loom.core.environment import process_variables
from loom.core.environment_variables import CONFIG_DIR_VARIABLE, ENVIRONMENT_VARIABLE
from loom.core.observability.config import ObservabilityConfig

APPLICATION_FACTORY: Final = "loom.http.fastapi.app:create_app"
INSTALL_HINT: Final = 'loom serve needs the rest extra: pip install "loom-kernel[rest]"'
WORKERS_METRICS_WARNING: Final = (
    "warning: with --workers {workers}, each worker keeps its own Prometheus metrics, so a "
    "scrape answers with the numbers of one worker only; run one worker per container and "
    "scale with replicas."
)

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
                    scope.enter_context(process_variables.scoped_loom_variable(name, str(value)))
            if not reload:
                warn_when_workers_split_metrics(workers)
            uvicorn.run(
                APPLICATION_FACTORY,
                factory=True,
                lifespan="on",
                host=host,
                port=port,
                workers=workers,
                reload=reload,
                log_config=None,
            )
    except ConfigError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc


def warn_when_workers_split_metrics(workers: int) -> None:
    """Print one warning to stderr when several workers would each keep their own metrics.

    Reads the configuration the workers will read. A configuration that does
    not load prints nothing: the workers report it.
    """
    if workers <= 1:
        return
    try:
        loaded = LoadedConfig.from_sources(resolvers=with_built_in_resolvers())
        metrics_enabled = ObservabilityConfig.from_context(loaded.config).prometheus.enabled
    except ConfigError:
        return
    if metrics_enabled:
        typer.echo(WORKERS_METRICS_WARNING.format(workers=workers), err=True)
