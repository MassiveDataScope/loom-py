"""Fixtures of the command-line tests: the process variables and the server of ``loom serve``."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import pytest
import typer
import uvicorn
import yaml
from typer.core import TyperCommand

from loom.cli.plugins import InstalledCommands
from loom.core.environment_variables import CONFIG_DIR_VARIABLE, ENVIRONMENT_VARIABLE
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.stores.sqlalchemy.schema import reset_registry
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.lambda_services import lambda_service

SRC = Path(__file__).resolve().parents[3] / "src"

_SAFE_APP: dict[str, Any] = {
    "name": "demo",
    "rest": {
        "docs_url": None,
        "redoc_url": None,
        "openapi_url": None,
        "auth": {
            "jwt": {
                "secret": "${oc.env:DEMO_JWT_SECRET}",
                "audience": "demo-api",
                "issuer": "demo-idp",
            }
        },
    },
}
_UNAUTHENTICATED_APP: dict[str, Any] = {
    "name": "demo",
    "rest": {"docs_url": None, "redoc_url": None, "openapi_url": None},
}

_MISSING_WORKER_QUEUE = (
    "services.worker.trigger.queue.name must name the queue it consumes, "
    "a key of sqs.queues (declared: alerts, jobs)"
)


class WriteConfig(Protocol):
    def __call__(self, path: Path, document: dict[str, Any]) -> Path: ...


class FreshLoom(Protocol):
    def __call__(
        self, *args: str, blocked: tuple[str, ...] = ()
    ) -> subprocess.CompletedProcess[str]: ...


@pytest.fixture
def write_config() -> WriteConfig:
    """Write a YAML configuration document to a path."""

    def _write(path: Path, document: dict[str, Any]) -> Path:
        path.write_text(yaml.safe_dump(document), encoding="utf-8")
        return path

    return _write


@pytest.fixture
def overlay_project(tmp_path: Path, write_config: WriteConfig) -> Path:
    """A base without authentication that only the production overlay fixes."""
    write_config(tmp_path / "base.yaml", {"app": _UNAUTHENTICATED_APP})
    write_config(tmp_path / "production.yaml", {"app": _SAFE_APP})
    return tmp_path


@pytest.fixture
def findings_of_every_kind() -> dict[str, Any]:
    """A configuration with an error, a warning, a silenced id, checked and skipped paths."""
    return {
        "app": {
            **_UNAUTHENTICATED_APP,
            "rest": {**_UNAUTHENTICATED_APP["rest"], "docs_url": "/docs"},
        },
        "observability": {"log": {"format": "json"}},
        "checks": {"silenced": ["loom.cursors.E001"]},
    }


@pytest.fixture
def fresh_loom() -> FreshLoom:
    """Run the CLI in a subprocess with optional dependencies blocked."""

    def _run_cli(*args: str, blocked: tuple[str, ...] = ()) -> subprocess.CompletedProcess[str]:
        """Run ``loom`` in a clean interpreter, with *blocked* modules made unimportable."""
        script = (
            "import sys\n"
            f"for name in {blocked!r}:\n"
            "    sys.modules[name] = None\n"
            f"sys.argv = ['loom', *{args!r}]\n"
            "from loom.cli import main\n"
            "main()\n"
        )
        return subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": str(SRC)},
        )

    return _run_cli


@pytest.fixture
def undumpable_config(tmp_path: Path) -> Iterator[Path]:
    config = tmp_path / "input.yaml"
    config.write_text("secret: 0x" + "f" * 800 + "\n", encoding="utf-8")
    original_limit = sys.get_int_max_str_digits()
    sys.set_int_max_str_digits(640)
    try:
        yield config
    finally:
        sys.set_int_max_str_digits(original_limit)


_API_SOURCE = """\
from loom.core.command import Command
from loom.core.job.job import Job
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case import Input
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute


class Order(BaseModel):
    __tablename__ = "manifest_orders"
    id: int = ColumnField(primary_key=True, autoincrement=True)


class GetOrder(UseCase[Order, int]):
    async def execute(self, order_id: int) -> int:
        return order_id


class ListOrders(UseCase[Order, int]):
    async def execute(self) -> int:
        return 0


class OrdersInterface(RestInterface[Order]):
    prefix = "/orders"
    routes = (
        RestRoute(use_case=GetOrder, method="get", path="/{order_id}", public=True),
        RestRoute(use_case=ListOrders, method="GET", path=""),
        RestRoute(use_case=ListOrders, method="DELETE", path=""),
    )


class AdminInterface(RestInterface[Order]):
    prefix = "/admin"
    routes = (RestRoute(use_case=ListOrders, method="POST", path="/purge"),)


class InvoiceArrived(Command, frozen=True):
    number: str


class ImportInvoice(Job[None]):
    async def execute(self, invoice: InvoiceArrived = Input()) -> None:
        return None
"""

_OUTSIDE_SOURCE = """\
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.stores.dynamodb import DynamoDBTable


class Note(BaseModel):
    __tablename__ = "manifest_notes"
    id: int = ColumnField(primary_key=True, autoincrement=True)


class Line(BaseModel):
    __tablename__ = "manifest_lines"
    order_id: int = ColumnField(primary_key=True)
    position: int = ColumnField(primary_key=True)


class Ledger(BaseModel):
    __tablename__ = "manifest_ledgers"
    __store__ = "carts"
    __table__ = DynamoDBTable(partition_key="id")
    id: str = ColumnField(primary_key=True)


class ReadLedger(UseCase[Ledger, int]):
    async def execute(self) -> int:
        return 0
"""
"""Models, and a use case, of a sibling module ``app.packages`` does not scan."""

_QUEUE_URL = "https://sqs.eu-west-1.amazonaws.com/123456789012/shop-jobs"
_ALERTS_URL = "https://sqs.eu-west-1.amazonaws.com/123456789012/shop-alerts"

Edit = Callable[[dict[str, Any]], dict[str, Any]]


def _config(package: str) -> dict[str, Any]:
    admin_auth = {
        "jwt": {
            "secret": "${secrets:admin_key}",
            "audience": "shop-admin",
            "issuer": "shop-idp",
            "algorithms": ["HS256"],
        }
    }
    return {
        "app": {
            "name": "shop",
            "packages": [package],
            "rest": {
                "docs_url": None,
                "redoc_url": None,
                "openapi_url": None,
                "auth": {
                    "jwt": {
                        "secret": "${secrets:jwt}",
                        "audience": "shop-api",
                        "issuer": "shop-idp",
                        "algorithms": ["HS256"],
                    }
                },
                "disable_routes": [{"method": "DELETE", "path": "/orders"}],
                "interfaces": {
                    "health": {
                        "prefix": "/status",
                        "routes": [
                            {
                                "use_case": f"{package}.api:ListOrders",
                                "method": "GET",
                                "path": "",
                                "public": True,
                            }
                        ],
                    }
                },
            },
        },
        "stores": {
            "default": {"backend": "sqlalchemy", "url": "${ secrets : 'db_url' }"},
            "reports": {"backend": "none"},
            "settings": {"cursors": {"signing": "unsigned"}},
        },
        "secrets": {
            "jwt": {"secretsmanager": "/shop/jwt.path"},
            "admin_key": {"secretsmanager": "/shop/admin-key"},
            "admin_audience": {"ssm": "/shop/admin-audience"},
            "db_url": {"ssm": "/shop/db-url"},
        },
        "sqs": {"queues": {"jobs": {"url": _QUEUE_URL}, "alerts": {"url": _ALERTS_URL}}},
        "checks": {"silenced": ["loom.cursors.E001"]},
        "services": {
            "defaults": {"lambda": {"handler": "entry.handler"}},
            "public": _trigger("http", ["jwt"], interfaces=["OrdersInterface", "health"]),
            "admin": _trigger(
                "http",
                ["jwt", "admin_key", "admin_audience"],
                interfaces=["AdminInterface"],
                auth=admin_auth,
            ),
            "worker": _trigger("jobs", queue={"name": "jobs", "batch_size": 5}),
            "invoices_in": _trigger(
                "eventbridge",
                job="ImportInvoice",
                identity={"subject": "svc:invoices", "roles": ["invoice_importer"]},
                maximum_retry_attempts=1,
            ),
            "alerts": _trigger("sns", queue={"name": "alerts"}, job="ImportInvoice"),
        },
    }


def _trigger(source: str, secrets: Sequence[str] = (), **declared: Any) -> dict[str, Any]:
    if source in {"eventbridge", "s3", "sns", "schedule"}:
        declared = {"identity": {"subject": "svc:test"}, **declared}
    return lambda_service({"source": source, **declared}, secrets=secrets)


_DELETE = object()


@dataclass(frozen=True, slots=True)
class SetKey:
    """An edit setting the dotted *key* to *value*, or deleting it for ``_DELETE``."""

    key: str
    value: object

    def __call__(self, config: dict[str, Any]) -> dict[str, Any]:
        *parents, leaf = self.key.split(".")
        node = config
        for part in parents:
            node = node.setdefault(part, {})
        if self.value is _DELETE:
            del node[leaf]
        else:
            node[leaf] = self.value
        return config


def _unchanged(config: dict[str, Any]) -> dict[str, Any]:
    return config


@dataclass(frozen=True, slots=True)
class Edits:
    """The *edits*, applied in order as one edit."""

    edits: tuple[Edit, ...]

    def __call__(self, config: dict[str, Any]) -> dict[str, Any]:
        for edit in self.edits:
            config = edit(config)
        return config


@dataclass(frozen=True, slots=True)
class Project:
    """Write ``base.yaml`` for the application package with the requested config edits."""

    root: Path
    package: str

    def __call__(self, *edits: Edit) -> Path:
        path = self.root / "base.yaml"
        config = _config(self.package)
        for edit in edits:
            config = edit(config)
        path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
        return path


@dataclass(frozen=True, slots=True)
class Declare:
    """Write *python* into the application package; return the edit setting *key* to *value*.

    ``PACKAGE`` in either names the application package; the sibling module
    ``PACKAGE_outside``, holding models ``app.packages`` does not scan, is
    written too.
    """

    code: Path
    package: str

    def __call__(self, key: str | None, value: object, python: str) -> Edit:
        (self.code / f"{self.package}_outside.py").write_text(_OUTSIDE_SOURCE, encoding="utf-8")
        (self.code / self.package / "declared.py").write_text(
            python.replace("PACKAGE", self.package)
        )
        if key is None:
            return _unchanged
        rendered = json.loads(json.dumps(value).replace("PACKAGE", self.package))
        return SetKey(key, rendered)


@pytest.fixture
def package(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """A unique application package name, unloaded and off the import path afterwards."""
    name = f"manifest_shop_{uuid.uuid4().hex}"
    monkeypatch.setattr(sys, "path", list(sys.path))
    yield name
    for module in [module for module in sys.modules if module.startswith(name)]:
        del sys.modules[module]


@pytest.fixture
def project(tmp_path: Path, package: str) -> Project:
    """Write application code and a ``base.yaml`` with the requested config edits."""
    code = tmp_path / "src" / package
    code.mkdir(parents=True)
    (code / "__init__.py").write_text("", encoding="utf-8")
    (code / "api.py").write_text(_API_SOURCE, encoding="utf-8")
    return Project(tmp_path, package)


@pytest.fixture
def declare(project: Project, tmp_path: Path, package: str) -> Declare:
    """Declarations written into the package that *project* created."""
    del project
    return Declare(tmp_path / "src", package)


@pytest.fixture
def literal_auth_config(project: Project, auth_section: str, auth_canary: str) -> Path:
    """Write a deployment with a literal JWT key and every check enabled."""
    return project(
        SetKey("checks", _DELETE),
        SetKey("stores.settings.cursors", _DELETE),
        SetKey(f"{auth_section}.jwt.secret", auth_canary),
    )


class DeployAwsClient:
    """AWS SDK responses for the deployment's written references."""

    def __init__(self, key_file: Path) -> None:
        self._secrets = {
            "/shop/jwt": json.dumps({"path": str(key_file)}),
            "/shop/admin-key": str(key_file),
        }
        self._parameters = {
            "/shop/db-url": "sqlite+aiosqlite:///:memory:",
            "/shop/admin-audience": "shop-admin",
        }

    def get_secret_value(self, *, SecretId: str) -> dict[str, str]:  # noqa: N803
        return {"SecretString": self._secrets[SecretId]}

    def get_parameter(
        self,
        *,
        Name: str,
        WithDecryption: bool,  # noqa: N803
    ) -> dict[str, dict[str, str]]:
        return {"Parameter": {"Value": self._parameters[Name]}}


@pytest.fixture
def resolvable(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Serve deployment placeholders through the AWS port with mounted JWT keys."""
    key_file = tmp_path / "jwt.key"
    key_file.write_text("a-signing-key-of-at-least-thirty-two-bytes", encoding="utf-8")
    FakeAwsIsland(client=DeployAwsClient(key_file)).install(monkeypatch)


class RecordingServer:
    """Stands for ``uvicorn.run``: records the call, and the variables it would see."""

    def __init__(self) -> None:
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
        self.seen_variables: dict[str, str | None] = {}
        self.raises: Exception | None = None

    def __call__(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append((args, kwargs))
        self.seen_variables = {
            name: os.environ.get(name) for name in (CONFIG_DIR_VARIABLE, ENVIRONMENT_VARIABLE)
        }
        if self.raises is not None:
            raise self.raises


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> RecordingServer:
    """Replace the uvicorn entry point; the variables ``loom serve`` exports are undone after."""
    for name in (CONFIG_DIR_VARIABLE, ENVIRONMENT_VARIABLE):
        monkeypatch.delenv(name, raising=False)
    recording = RecordingServer()
    monkeypatch.setattr(uvicorn, "run", recording)
    return recording


@pytest.fixture
def without_uvicorn(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make ``import uvicorn`` fail as it does when the rest extra is not installed."""
    monkeypatch.setitem(sys.modules, "uvicorn", None)


@pytest.fixture
def uvicorn_missing_a_dependency(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    """Make ``import uvicorn`` fail on a module of its own, as a broken install does.

    Returns:
        The name of the missing module.
    """
    missing = "uvicorn_dependency_not_installed"
    (tmp_path / "uvicorn").mkdir()
    (tmp_path / "uvicorn" / "__init__.py").write_text(f"import {missing}\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, "uvicorn")
    return missing


@pytest.fixture
def plugin_app() -> typer.Typer:
    """A plugin with one command, ``hello``."""
    plugin = typer.Typer()

    @plugin.command("hello")
    def hello() -> None:
        typer.echo("hello from the plugin")

    return plugin


@pytest.fixture
def unbuildable_app() -> typer.Typer:
    """A plugin whose command annotates a parameter with a name that does not exist."""
    plugin = typer.Typer()

    def hello(name: str) -> None:
        typer.echo(name)

    hello.__annotations__["name"] = "Absent"
    plugin.command("hello")(hello)
    return plugin


@pytest.fixture
def standalone_app() -> typer.Typer:
    """A plugin whose class builds one command but cannot hold it as a group."""
    plugin = typer.Typer(cls=TyperCommand)  # type: ignore[arg-type]
    plugin.command("hello")(lambda: None)
    return plugin


@pytest.fixture
def loom_app() -> typer.Typer:
    """A ``loom`` tree with one command and one group of its own, as the real one has."""
    tree = typer.Typer(no_args_is_help=True)

    @tree.command("check")
    def check() -> None:
        typer.echo("checked")

    tree.add_typer(typer.Typer(), name="schema")
    return tree


@pytest.fixture
def raising_module(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> str:
    """A module whose import raises the exception the test parametrizes, as source.

    Returns:
        The module name.
    """
    name = "loom_cli_plugin_that_raises"
    (tmp_path / f"{name}.py").write_text(f"raise {request.param}\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, name, raising=False)
    return name


class AddCommands(Protocol):
    def __call__(self, installed: InstalledEntryPoints) -> list[str]: ...


@pytest.fixture
def add_commands(loom_app: typer.Typer) -> AddCommands:
    """Add the commands of a set of entry points to ``loom_app``, returning the warnings."""

    def _add(installed: InstalledEntryPoints) -> list[str]:
        warnings: list[str] = []
        InstalledCommands(installed).add_to(loom_app, warn=warnings.append)
        return warnings

    return _add


@pytest.fixture
def installed_plugins(tmp_path: Path) -> Path:
    """A path holding a distribution that registers a working and a broken command.

    Returns:
        The directory to put on the import path.
    """
    (tmp_path / "greet_plugin.py").write_text(
        "import typer\napp = typer.Typer(help='Say hello.')\n"
        "@app.command()\ndef hello() -> None:\n    typer.echo('hello')\n"
    )
    dist_info = tmp_path / "greet_plugin-1.0.dist-info"
    dist_info.mkdir()
    (dist_info / "METADATA").write_text("Metadata-Version: 2.1\nName: greet-plugin\nVersion: 1.0\n")
    (dist_info / "entry_points.txt").write_text(
        "[loom.cli.commands]\ngreet = greet_plugin:app\nbroken = greet_plugin:missing\n"
    )
    return tmp_path


SCHEMA_URL = "postgresql+asyncpg://app@db.invalid/notes"
"""A store URL that resolves to no server."""

_SCOPED_MODELS = """
from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import Integer, String


class Note(BaseModel, RowScoped):
    __tablename__ = "notes"
    owner_id: str = ScopedField(String(36), primary_key=True, scope="owner")
    id: int = ColumnField(Integer, primary_key=True)
"""

_UNDECLARED_MODELS = """
from loom.core.model import BaseModel, ColumnField
from loom.core.model.types import Integer


class Shelf(BaseModel):
    __tablename__ = "shelves"
    id: int = ColumnField(Integer, primary_key=True)
"""


class WritePackage(Protocol):
    """Write the package ``name`` with ``models`` as its models module; its name comes back."""

    def __call__(self, name: str, models: str) -> str: ...


class SchemaConfigFile(Protocol):
    """Write ``base.yaml`` with one ``sqlalchemy`` store over *packages*."""

    def __call__(self, *packages: str, omitted: tuple[str, ...] = ()) -> Path: ...


@pytest.fixture
def schema_config(tmp_path: Path) -> SchemaConfigFile:
    def written(*packages: str, omitted: tuple[str, ...] = ()) -> Path:
        schema = {
            "mode": "external",
            "name": "notes",
            "roles": {"owner": "notes_owner", "migrator": "notes_migrator"},
            "database_users": {"notes_rw": {"login": True, "access": "write"}},
            "scopes": {"owner": "identity.tenant"},
            "guard": "loom_guard_notes",
            "groups": {"readers": "notes_readers", "writers": "notes_writers"},
            "version_tables": {"structure": "alembic_version", "data": "alembic_version_data"},
        }
        store = {
            "backend": "sqlalchemy",
            "url": SCHEMA_URL,
            "connect_timeout": 3,
            "schema": {key: value for key, value in schema.items() if key not in omitted},
        }
        app = {"name": "notes", "code_path": str(tmp_path), "packages": list(packages)}
        path = tmp_path / "base.yaml"
        path.write_text(yaml.safe_dump({"app": app, "stores": {"default": store}}))
        return path

    return written


@pytest.fixture
def write_package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[WritePackage]:
    def written(name: str, models: str) -> str:
        package = tmp_path / name
        package.mkdir()
        (package / "__init__.py").write_text("")
        (package / "models.py").write_text(models)
        return name

    monkeypatch.setattr(sys, "path", list(sys.path))
    yield written
    reset_registry()


@pytest.fixture
def notes_package(write_package: WritePackage) -> str:
    """The package ``schema_cli_notes``, holding one row-scoped model."""
    return write_package("schema_cli_notes", _SCOPED_MODELS)


@pytest.fixture
def shelves_package(write_package: WritePackage) -> str:
    """The package ``schema_cli_shelves``, one unscoped model that declares no privilege."""
    return write_package("schema_cli_shelves", _UNDECLARED_MODELS)


@pytest.fixture
def guarded_config(schema_config: SchemaConfigFile, notes_package: str) -> Path:
    """A configuration declaring a row-scoped model, so the commands need a guard."""
    return schema_config(notes_package)


@pytest.fixture
def plain_config(schema_config: SchemaConfigFile) -> Path:
    """A configuration declaring no row-scoped model."""
    return schema_config()


@pytest.fixture
def unguarded_config(schema_config: SchemaConfigFile, shelves_package: str) -> Path:
    """A store without a guard over one unscoped model that declares no privilege."""
    return schema_config(shelves_package, omitted=("guard", "scopes"))


@pytest.fixture
def roleless_config(schema_config: SchemaConfigFile) -> Path:
    """A store declaring neither a guard nor roles, over no model."""
    return schema_config(omitted=("guard", "roles"))


@pytest.fixture
def store_overlay(guarded_config: Path) -> Path:
    """An overlay declaring the store; *guarded_config* becomes a base that declares none."""
    document = yaml.safe_load(guarded_config.read_text())
    overlay = guarded_config.with_name("deploy.yaml")
    overlay.write_text(yaml.safe_dump({"stores": document["stores"]}))
    document["stores"] = {"default": {"backend": "none"}}
    guarded_config.write_text(yaml.safe_dump(document))
    return overlay


@pytest.fixture
def schema_logins(monkeypatch: pytest.MonkeyPatch) -> None:
    """No login URL or config directory set, and the declared users' passwords."""
    for name in ("LOOM_SUPERUSER_URL", "LOOM_VERIFY_URL", "LOOM_MIGRATOR_URL", CONFIG_DIR_VARIABLE):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_DB_PASSWORD_NOTES_MIGRATOR", "m1grator")
    monkeypatch.setenv("LOOM_DB_PASSWORD_NOTES_RW", "s3cret")
