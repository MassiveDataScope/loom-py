"""``loom check --deploy``: run the deploy checks without starting the application.

Meant for CI: it loads the configuration the application would load, runs
every deploy check whatever the environment, prints each finding with its id
and hint, and exits ``1`` when an error remains. loom's checks read keys as
written and resolve no placeholder; the configuration loads with loom's
default resolvers, so a ``${secrets:<name>}`` value no check reads is left alone.

The checks of a configuration path run when the configuration declares it
(``app.rest`` also when ``app.entry`` is ``fastapi``), and the report lists
the paths it ``checked:`` and ``skipped:``. The command cannot tell which kind
of process a configuration is for: a worker may share ``app.rest`` with the
API. ``--skip app.rest`` (repeatable, a configuration path) leaves out what
the process does not run, as the worker and the runners do at startup.

``app.code_path`` (``src`` by default, relative to the first file) joins the
import path as ``create_app`` adds it, so the modules of ``checks.modules``
import here as they do at startup.

``--format json`` writes one :class:`~loom.cli.report.CheckReportDocument`
to stdout instead of the text report, with the same exit status; a usage
error (status ``2``) writes none. What the application's modules print while
they load goes to stderr.
"""

from __future__ import annotations

import sys
from contextlib import nullcontext, redirect_stdout
from enum import StrEnum
from pathlib import Path
from typing import Annotated

import msgspec
import typer

from loom.cli.report import CheckReportDocument
from loom.composition.project import Project
from loom.core.checks import DeployReport
from loom.core.config.errors import ConfigError
from loom.core.environment import Environment
from loom.jobs.aws.queue import QueueConfig
from loom.serverless.aws.lambda_.services import ServicesConfig
from loom.serverless.aws.lambda_.trigger_jobs import ServiceJobs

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


class ReportFormat(StrEnum):
    """How ``loom check`` writes its report."""

    TEXT = "text"
    JSON = "json"


FormatOption = Annotated[
    ReportFormat,
    typer.Option(
        "--format", case_sensitive=False, help="text for people, json for tools reading stdout."
    ),
]


def check(
    config: ConfigArgument = None,
    deploy: Annotated[bool, typer.Option("--deploy", help="Run the deploy checks.")] = False,
    env: EnvOption = None,
    skip: SkipOption = None,
    report_format: FormatOption = ReportFormat.TEXT,
) -> None:
    """Run the deploy checks against the configuration, for CI."""
    if not deploy:
        typer.echo("only deploy checks exist: run 'loom check --deploy [config]'.", err=True)
        raise typer.Exit(2)
    as_json = report_format is ReportFormat.JSON
    document = CheckReportDocument()
    with redirect_stdout(sys.stderr) if as_json else nullcontext():
        try:
            project, report = check_config(config or [], env, tuple(skip or ()))
            document = CheckReportDocument.from_report(report, project.environment)
            if not as_json:
                for line in report.lines(project.environment):
                    typer.echo(line)
            declared = ServicesConfig.declared_in(project.config)
            queues = declared.consumed_queues(QueueConfig.declared_in(project.config))
            if declared.has_job_triggers:
                jobs = ServiceJobs.resolve(
                    project.config, declared, project.discovered.jobs, queues
                )
                document = msgspec.structs.replace(
                    document, jobs_without_service=jobs.without_service.names
                )
        except ConfigError as exc:
            document = msgspec.structs.replace(document, config_error=str(exc))
    if as_json:
        typer.echo(document.to_json())
    else:
        for name in document.jobs_without_service:
            typer.echo(f"WARNING no service runs the job {name}")
        if document.config_error is not None:
            typer.echo(document.config_error, err=True)
    if document.is_failure:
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
