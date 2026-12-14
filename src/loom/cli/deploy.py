"""``loom deploy``: what each Lambda needs deployed, and whether each one composes.

``manifest`` prints, as JSON for the deployment tool, what each function of
``lambda.functions`` needs deployed; it resolves no placeholder. ``verify``
loads the project as a function loads it and composes each function, resolving
the placeholders it reads; it serves nothing. Both first run the deploy checks
``loom check --deploy`` runs, whose findings go to stderr.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Annotated

import msgspec
import typer

from loom.cli.check import ConfigArgument, EnvOption, SkipOption, check_config
from loom.composition.project import Project
from loom.core.config.errors import ConfigError
from loom.serverless.aws.lambda_.functions import LambdaConfig
from loom.serverless.aws.lambda_.handler import LambdaRuntime
from loom.serverless.aws.lambda_.manifest import DeployManifest

deploy_app = typer.Typer(no_args_is_help=True, help="Describe what a deployment needs.")

FunctionOption = Annotated[
    str | None, typer.Option("--function", help="Only this function of lambda.functions.")
]


@deploy_app.command("manifest")
def manifest(
    config: ConfigArgument = None,
    function: FunctionOption = None,
    env: EnvOption = None,
    skip: SkipOption = None,
) -> None:
    """Print the deploy manifest of lambda.functions once the deploy checks pass."""
    try:
        project = _passing_deploy_checks(config, env, skip)
        document = DeployManifest.from_project(project, function)
    except ConfigError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
    encoded = msgspec.json.encode(document, order="sorted")
    typer.echo(msgspec.json.format(encoded, indent=2).decode())


@deploy_app.command("verify")
def verify(
    config: ConfigArgument = None,
    function: FunctionOption = None,
    env: EnvOption = None,
    skip: SkipOption = None,
) -> None:
    """Compose each function of lambda.functions as at start-up, and serve nothing.

    Loads the project as a function loads it, observability included, resolving
    the placeholders the functions read, so it needs the credentials of the
    deployment. The application's log records go to stderr in its format, so
    stdout carries only one verdict per function.
    Exits 1 on the first function that cannot be composed, naming it. An unknown
    *function* is refused before anything resolves.
    """
    try:
        written = _passing_deploy_checks(config, env, skip)
        names = list(LambdaConfig.declared_in(written.config).deployed_functions(function))
        project = written.for_startup(log_stream=sys.stderr)
    except ConfigError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
    for name in names:
        try:
            project.compose(LambdaRuntime(function=name))
        except Exception as exc:
            typer.echo(f"lambda.functions.{name} cannot be composed: {exc}", err=True)
            raise typer.Exit(1) from exc
        typer.echo(f"lambda.functions.{name} composes")


def _passing_deploy_checks(
    config: list[Path] | None, env: str | None, skip: list[str] | None
) -> Project:
    """Run the deploy checks on *config*, print their findings to stderr, return the project.

    Raises:
        typer.Exit: With code 1 when a check of level error fails.
        typer.BadParameter: When a *skip* path matches no check set and no
            declared configuration key.
        ConfigError: When the configuration does not load.
    """
    project, report = check_config(config or [], env, tuple(skip or ()))
    for line in report.lines(project.environment):
        typer.echo(line, err=True)
    if report.errors:
        raise typer.Exit(1)
    return project
