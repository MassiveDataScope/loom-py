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
from loom.jobs.aws.queue import QueueConfig
from loom.serverless.aws.lambda_.functions import LambdaConfig
from loom.serverless.aws.lambda_.trigger_jobs import TriggerJobs

ConfigArgument = Annotated[
    list[Path] | None,
    typer.Argument(
        help="Config files or directories (base.yaml plus the overlay), merged left to "
        "right; defaults to LOOM_CONFIG_DIR, else ./config."
    ),
]


def _parse_environment(raw: str) -> Environment:
    """Parse the value of ``--env``; an unknown one is a usage error."""
    try:
        return Environment.parse(raw, source="--env")
    except ConfigError as exc:
        raise typer.BadParameter(str(exc)) from exc


EnvOption = Annotated[
    Environment | None,
    typer.Option(
        "--env",
        parser=_parse_environment,
        metavar="NAME",
        help="Environment picking the overlay: local, test, development (dev, develop), "
        "staging (stg) or production (prod); defaults to LOOM_ENV.",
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
        for line in report.lines(project.environment):
            typer.echo(line)
        declared = LambdaConfig.declared_in(project.config)
        queues = declared.consumed_queues(QueueConfig.declared_in(project.config))
        if declared.has_job_triggers:
            jobs = TriggerJobs.from_jobs(project.discovered.jobs)
            jobs.check(project.config, declared, queues)
            for name in jobs.without_function(project.config, declared).names:
                typer.echo(f"WARNING no function of lambda.functions runs the job {name}")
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
