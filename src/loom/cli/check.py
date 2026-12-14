"""``loom check --deploy``: run the deploy checks without starting the application.

Meant for CI: it loads the configuration the application would load, runs
every deploy check whatever the environment, prints each finding with its id
and hint, and exits ``1`` when an error remains. loom's checks read keys as
written and resolve no placeholder; the configuration loads with loom's
default resolvers, so a ``${secrets:...}`` value no check reads is left alone.

The checks of a configuration path run when the configuration declares it
(``app.rest`` also when ``app.entry`` is ``fastapi``), and the report lists
the paths it ``checked:`` and ``skipped:``. The command cannot tell which kind
of process a configuration is for: a worker may share ``app.rest`` with the
API. ``--skip app.rest`` (repeatable, a configuration path) leaves out what
the process does not run, as the worker and the runners do at startup.

``app.code_path`` (``src`` by default, relative to the first file) joins the
import path as ``create_app`` adds it, so the modules of ``checks.modules``
import here as they do at startup.
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from loom.composition.project import Project
from loom.core.checks import DeployReport
from loom.core.config.errors import ConfigError
from loom.core.environment import Environment
from loom.serverless.aws.lambda_.functions import LambdaConfig
from loom.serverless.aws.lambda_.trigger_jobs import TriggerJobs

ConfigArgument = Annotated[
    list[Path] | None,
    typer.Argument(
        help="Config files or directories (base.yaml plus the overlay), merged left to "
        "right; defaults to LOOM_CONFIG_DIR, else ./config."
    ),
]
EnvOption = Annotated[
    Environment | None,
    typer.Option(
        "--env", case_sensitive=False, help="Environment picking the overlay; defaults to LOOM_ENV."
    ),
]
SkipOption = Annotated[
    list[str] | None,
    typer.Option(
        "--skip", help="A configuration path whose checks to leave out, e.g. app.rest; repeatable."
    ),
]


def check(
    config: ConfigArgument = None,
    deploy: Annotated[bool, typer.Option("--deploy", help="Run the deploy checks.")] = False,
    env: EnvOption = None,
    skip: SkipOption = None,
) -> None:
    """Run the deploy checks against the configuration, for CI."""
    if not deploy:
        typer.echo("only deploy checks exist: run 'loom check --deploy [config]'.", err=True)
        raise typer.Exit(2)
    try:
        project, report = check_config(config or [], env, tuple(skip or ()))
        print_report(report, project.environment, err=False)
        TriggerJobs.from_jobs(project.discovered.jobs).check(
            LambdaConfig.declared_in(project.config)
        )
    except ConfigError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
    if report.errors:
        raise typer.Exit(1)


def check_config(
    config: list[Path], env: str | None, skip: tuple[str, ...]
) -> tuple[Project, DeployReport]:
    """Load *config* as written and run its deploy checks.

    *config* holds files or directories, merged left to right; an empty one
    checks the default config directory.

    Returns:
        The project as written, and the report of its deploy checks.

    Raises:
        ConfigError: When the configuration does not load.
        typer.BadParameter: When a *skip* path matches no check set and no
            declared configuration key.
    """
    project = Project.as_written(*(str(path) for path in config), environment=env)
    report = project.check(excluded=skip)
    unknown = project.check_run.unknown_paths(skip)
    if unknown:
        raise typer.BadParameter(
            f"{', '.join(unknown)} matches no check set and no declared configuration path",
            param_hint="--skip",
        )
    return project, report


def print_report(report: DeployReport, environment: Environment, *, err: bool) -> None:
    """Print the findings of a completed *report*, to stderr when *err*."""
    typer.echo(f"environment: {environment}", err=err)
    if report.checked:
        typer.echo(f"checked: {', '.join(report.checked)}", err=err)
    if report.skipped:
        typer.echo(f"skipped: {', '.join(s.describe() for s in report.skipped)}", err=err)
    if report.silenced:
        typer.echo(f"silenced: {', '.join(report.silenced)}", err=err)
    for result in report.results:
        typer.echo(f"{result.level.upper()} {result.describe()}", err=err)
    typer.echo(f"{len(report.errors)} error(s), {len(report.warnings)} warning(s)", err=err)
