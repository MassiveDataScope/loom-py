"""``loom schema``: the commands that prepare a row-scoped schema."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, NoReturn, TypeVar

import typer
import yaml

from loom.core.config import ConfigError, parse_failure_detail
from loom.core.config.keys import ConfigSection
from loom.core.environment import loom_variable
from loom.core.environment_variables import (
    DB_PASSWORD_PREFIX,
    MIGRATOR_URL_VARIABLE,
    SUPERUSER_URL_VARIABLE,
    VERIFY_URL_VARIABLE,
)
from loom.core.errors import InvalidValue
from loom.core.schema_names import SchemaNames
from loom.core.stores.catalog import BACKEND_KEY, DEFAULT_STORE, SQLALCHEMY_BACKEND

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncConnection

    from loom.core.stores.database import DatabaseConfig
    from loom.stores.sqlalchemy.alembic import StoreSchema
    from loom.stores.sqlalchemy.rls.verify import Report


_T = TypeVar("_T")
_STORES = str(ConfigSection.STORES)
_STORE_PATH = f"{_STORES}.{DEFAULT_STORE}"


schema_app = typer.Typer(no_args_is_help=True, help="Prepare a row-scoped schema.")
audit_app = typer.Typer(no_args_is_help=True, help="Operate the store's audit log.")
schema_app.add_typer(audit_app, name="audit")

_ConfigOption = Annotated[
    list[Path] | None,
    typer.Option(
        "--config",
        help=(
            "A config file or directory; repeat it to merge several, later ones winning. "
            "Defaults to LOOM_CONFIG_DIR, else ./config."
        ),
    ),
]


@schema_app.command("init")
def init(
    name: Annotated[str, typer.Argument(help="The application schema.")],
    config: Annotated[
        Path | None,
        typer.Option(
            "--config", readable=False, help="Merge the names into this configuration file."
        ),
    ] = None,
) -> None:
    """Derive the names around a schema once and write them into the configuration.

    Without ``--config`` the block is printed. With it the names are merged
    into ``stores.default.schema``, declaring the store with ``backend:
    sqlalchemy`` when the file does not; a name the product already changed
    is never overwritten.
    """
    try:
        block = _block(name, SchemaNames.derived(name))
        _write(config, block)
    except (ConfigError, InvalidValue) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc


def _write(config: Path | None, block: dict[str, Any]) -> None:
    """Merge and serialize the derived names, then write the file or print the YAML."""
    document = {} if config is None else _load(config)
    store = _section(_section(document, _STORES, _STORES), DEFAULT_STORE, _STORE_PATH)
    backend = store.setdefault(BACKEND_KEY, SQLALCHEMY_BACKEND)
    if backend != SQLALCHEMY_BACKEND:
        raise ConfigError(
            f"{_STORE_PATH}.{BACKEND_KEY} must be {SQLALCHEMY_BACKEND} for a row-scoped schema"
        )
    schema = _section(store, "schema", f"{_STORE_PATH}.schema")
    conflicts = _merge(schema, block, f"{_STORE_PATH}.schema")
    if conflicts:
        raise ConfigError(
            "these names differ from the derived ones and were kept: " + ", ".join(conflicts)
        )
    try:
        rendered = yaml.safe_dump(document, sort_keys=False)
    except Exception as exc:
        failure = type(exc).__name__
    else:
        if config is None:
            typer.echo(rendered, nl=False)
        else:
            config.write_text(rendered)
        return
    raise ConfigError(f"could not serialize the config file: {failure}")


def _load(config: Path) -> dict[str, Any]:
    """Read the config mapping and translate read or parse failures without file text."""
    try:
        loaded = yaml.safe_load(config.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except Exception as exc:
        failure = parse_failure_detail(exc)
    else:
        if loaded is None:
            return {}
        if not isinstance(loaded, dict):
            raise ConfigError("the config file must hold a mapping at its top level")
        return loaded
    raise ConfigError(f"could not read the config file: {failure}")


def _section(parent: dict[str, Any], key: str, path: str) -> dict[str, Any]:
    current = parent.get(key)
    if current is None:
        current = parent[key] = {}
    if not isinstance(current, dict):
        raise ConfigError(f"{path} must be a mapping")
    return current


def _block(name: str, names: SchemaNames) -> dict[str, Any]:
    return {
        "name": name,
        "guard": names.guard,
        "groups": {"readers": names.readers, "writers": names.writers},
        "version_tables": {"structure": names.version_table, "data": names.data_version_table},
    }


def _merge(target: dict[str, Any], values: dict[str, Any], path: str) -> list[str]:
    conflicts: list[str] = []
    for key, value in values.items():
        current = target.get(key)
        if current is None:
            target[key] = value
        elif isinstance(value, dict) and isinstance(current, dict):
            conflicts += _merge(current, value, f"{path}.{key}")
        elif current != value:
            conflicts.append(f"{path}.{key}")
    return conflicts


@schema_app.command("bootstrap")
def bootstrap(config: _ConfigOption = None) -> None:
    """Install or upgrade the guard and configure roles, as the superuser; idempotent.

    The superuser URL comes from ``LOOM_SUPERUSER_URL`` and the password of the
    migrator and of each database user with a login from ``LOOM_DB_PASSWORD_<USER>``.
    """
    from loom.stores.sqlalchemy.rls import apply_bootstrap

    try:
        schema = _store_schema(config)
        settings = schema.require_bootstrap("bootstraps")
        logins = [settings.roles.migrator] + [
            name for name, user in settings.database_users.items() if user.login
        ]
        passwords = {name: _env(DB_PASSWORD_PREFIX + name.upper()) for name in logins}
        superuser = _login(schema, SUPERUSER_URL_VARIABLE)
        asyncio.run(apply_bootstrap(superuser, settings, passwords))
    except ConfigError as exc:
        _fail(exc)
    typer.echo("guard is installed and configured")


@schema_app.command("verify")
def verify_schema(config: _ConfigOption = None) -> None:
    """Compare the database with the application; exit 1 on any drift.

    The URL comes from ``LOOM_VERIFY_URL``, else ``LOOM_SUPERUSER_URL``: the
    guard's configuration row needs a privileged reader. Audit partitions past
    the retention are listed, not counted as drift.
    """
    from loom.stores.sqlalchemy.rls import verify

    try:
        schema = _store_schema(config)
        verifier = _login(schema, VERIFY_URL_VARIABLE, SUPERUSER_URL_VARIABLE)
        report = asyncio.run(verify(verifier.url.reveal(), schema))
    except ConfigError as exc:
        _fail(exc)
    _print_report(report)
    if not report.ok:
        raise typer.Exit(1)


def _print_report(report: Report) -> None:
    """One line per finding, then one per audit partition past the retention."""
    for finding in report.findings:
        subject = f"{finding.table} " if finding.table else ""
        typer.echo(f"{subject}{finding.check}: expected {finding.expected}, found {finding.actual}")
    for partition in report.expired_audit_partitions:
        typer.echo(f"expired audit partition: {partition}")


@audit_app.command("drop-expired")
def drop_expired(config: _ConfigOption = None) -> None:
    """Drop the oldest audit partition past the retention, as the migrator; one per run."""
    from loom.stores.sqlalchemy.rls.integrity import AuditLog

    try:
        dropped = asyncio.run(
            _as_migrator(
                config, lambda connection: AuditLog.on(connection).drop_expired_partition()
            )
        )
    except ConfigError as exc:
        _fail(exc)
    typer.echo(f"dropped {dropped}" if dropped else "no audit partition is past the retention")


@audit_app.command("ensure-partitions")
def ensure_partitions(config: _ConfigOption = None) -> None:
    """Create the audit partitions missing in the next twelve months, as the migrator.

    Idempotent; meant for a scheduler between deploys (monthly is enough).
    """
    from loom.stores.sqlalchemy.rls.integrity import AuditLog

    try:
        created = asyncio.run(
            _as_migrator(config, lambda connection: AuditLog.on(connection).ensure_partitions())
        )
    except ConfigError as exc:
        _fail(exc)
    typer.echo(f"created {created} audit partition(s)")


async def _as_migrator(
    config: list[Path] | None, action: Callable[[AsyncConnection], Awaitable[_T]]
) -> _T:
    """Run *action* in one transaction as the migrator (``LOOM_MIGRATOR_URL``).

    The migrator connects with the store's driver arguments.
    """

    from loom.stores.sqlalchemy.engine import connect_store

    migrator = _login(_store_schema(config), MIGRATOR_URL_VARIABLE)
    async with connect_store(migrator) as connection, connection.begin():
        return await action(connection)


def _store_schema(config: list[Path] | None) -> StoreSchema:
    from loom.stores.sqlalchemy.alembic import StoreSchema

    return StoreSchema.from_config(*config or ())


def _login(schema: StoreSchema, *variables: str) -> DatabaseConfig:
    """The store section at the URL of the first of *variables* that is set.

    Raises:
        ConfigError: When none is set, or the URL does not fit the section,
            naming the variable.
    """
    variable = next((name for name in variables if loom_variable(name)), variables[-1])
    return schema.database_at(_env(variable), source=variable)


def _env(name: str) -> str:
    value = loom_variable(name)
    if not value:
        raise ConfigError(f"set {name}")
    return value


def _fail(exc: Exception) -> NoReturn:
    typer.echo(str(exc), err=True)
    raise typer.Exit(1) from exc
