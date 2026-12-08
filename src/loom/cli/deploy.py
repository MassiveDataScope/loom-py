"""``loom deploy``: what each Lambda needs deployed, and whether each one starts.

``manifest`` prints, as JSON for the deployment tool, what each function of
``lambda.functions`` needs deployed; it resolves no placeholder. ``verify``
composes each function as it starts, resolving the placeholders it reads, and
serves nothing. Both load the configuration as ``loom check --deploy`` loads it
and must pass the same deploy checks, whose findings go to stderr.
"""

from __future__ import annotations

from typing import Annotated

import msgspec
import typer

from loom.cli.check import ConfigArgument, check_config, print_report
from loom.core.config.errors import ConfigError
from loom.serverless.aws.lambda_.functions import declared_lambda
from loom.serverless.aws.lambda_.handler import LambdaRuntime
from loom.serverless.aws.lambda_.manifest import DeployManifest

deploy_app = typer.Typer(no_args_is_help=True, help="Describe what a deployment needs.")


@deploy_app.command("manifest")
def manifest(
    config: ConfigArgument = None,
    function: Annotated[
        str | None,
        typer.Option("--function", help="Only this function of lambda.functions."),
    ] = None,
    env: Annotated[
        str | None,
        typer.Option("--env", help="Environment picking the overlay; defaults to LOOM_ENV."),
    ] = None,
    skip: Annotated[
        list[str] | None,
        typer.Option(
            "--skip",
            help="A configuration path whose checks to leave out, e.g. app.rest; repeatable.",
        ),
    ] = None,
) -> None:
    """Print the deploy manifest of lambda.functions once the deploy checks pass."""
    try:
        checked = check_config(config or [], env, tuple(skip or ()))
        print_report(checked, err=True)
        if checked.report.errors:
            raise typer.Exit(1)
        document = DeployManifest.from_project(checked.project, function)
    except ConfigError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
    encoded = msgspec.json.encode(document, order="sorted")
    typer.echo(msgspec.json.format(encoded, indent=2).decode())


@deploy_app.command("verify")
def verify(
    config: ConfigArgument = None,
    function: Annotated[
        str | None,
        typer.Option("--function", help="Only this function of lambda.functions."),
    ] = None,
    env: Annotated[
        str | None,
        typer.Option("--env", help="Environment picking the overlay; defaults to LOOM_ENV."),
    ] = None,
    skip: Annotated[
        list[str] | None,
        typer.Option(
            "--skip",
            help="A configuration path whose checks to leave out, e.g. app.rest; repeatable.",
        ),
    ] = None,
) -> None:
    """Compose each function of lambda.functions as it starts, and serve nothing.

    Resolves the placeholders the functions read, so it needs the credentials
    of the deployment. Exits 1 on the first function that cannot start, naming it.
    """
    try:
        checked = check_config(config or [], env, tuple(skip or ()))
        print_report(checked, err=True)
        if checked.report.errors:
            raise typer.Exit(1)
        names = declared_lambda(checked.config).deployed_names(function)
    except ConfigError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
    for name in names:
        try:
            checked.project.compose(LambdaRuntime(function=name))
        except Exception as exc:
            typer.echo(f"lambda.functions.{name} cannot start: {exc}", err=True)
            raise typer.Exit(1) from exc
        typer.echo(f"lambda.functions.{name} starts")
