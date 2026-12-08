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

from loom.cli.check import ConfigArgument, EnvOption, SkipOption, check_config, print_report
from loom.composition.checked import CheckedProject
from loom.core.config.errors import ConfigError
from loom.core.logger.install import write_logs_to
from loom.serverless.aws.lambda_.functions import declared_lambda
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
        checked = _passing_deploy_checks(config, env, skip)
        document = DeployManifest.from_project(checked.project, function)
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
    Exits 1 on the first function that does not compose, naming it. An unknown
    *function* is refused before anything resolves.
    """
    try:
        checked = _passing_deploy_checks(config, env, skip)
        names = list(declared_lambda(checked.config).deployed_functions(function))
        project = checked.startup_project()
        write_logs_to(sys.stderr)
    except ConfigError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
    for name in names:
        try:
            project.compose(LambdaRuntime(function=name))
        except Exception as exc:
            typer.echo(f"lambda.functions.{name} does not compose: {exc}", err=True)
            raise typer.Exit(1) from exc
        typer.echo(f"lambda.functions.{name} composes")


def _passing_deploy_checks(
    config: list[Path] | None, env: str | None, skip: list[str] | None
) -> CheckedProject:
    """Run the deploy checks on *config* and print their findings to stderr.

    Raises:
        typer.Exit: With code 1 when a check of level error fails.
        typer.BadParameter: When a *skip* path matches no check set and no
            declared configuration key.
        ConfigError: When the configuration does not load.
    """
    checked = check_config(config or [], env, tuple(skip or ()))
    print_report(checked, err=True)
    if checked.report.errors:
        raise typer.Exit(1)
    return checked
