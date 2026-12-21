"""Fixtures shared by the tests that compose an application."""

from __future__ import annotations

import asyncio
import importlib
import sys
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from dataclasses import replace
from importlib.metadata import EntryPoint
from importlib.util import find_spec
from pathlib import Path
from types import ModuleType
from typing import Any, NamedTuple, Protocol

import pytest
import pytest_asyncio
import yaml

from loom.composition import AppConfig, Application, Project, Recipe, Runtime, create_app
from loom.core.config import ConfigContext
from loom.core.model import BaseModel, ColumnField
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores import StorePluginContext
from loom.rest.model import RestInterface
from loom.testing import LambdaTestClient, make
from tests.helpers.aws import moto_client
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.composition import (
    SQLITE_STORE,
    ProjectFactory,
    Serving,
    WriteConfig,
    composition_project,
)
from tests.helpers.deploy_checks import BILLING
from tests.helpers.installed import LoadedEntryPoint
from tests.helpers.jobs import BROKER
from tests.helpers.lambda_jobs import jobs_queue, jobs_trigger
from tests.helpers.lambda_services import lambda_service
from tests.helpers.loops import event_loops
from tests.helpers.package_writer import PackageWriter, ScanPackage
from tests.helpers.sql import (
    DEFAULT_ROLES,
    DEFAULT_URL,
    FakeClickHouseClient,
    RecordingClientFactory,
)
from tests.helpers.store_plugins import FAKE, WITHOUT_ITS_DRIVER
from tests.unit.composition.doubles import (
    LEDGER,
    RECORDING_STORE_ENTRIES,
    STORE_CONTEXTS,
    AcmeLedgerStoreEntry,
    AcmeProbeAdapter,
    LedgerEntries,
    PerStoreRuntime,
    StoreAccount,
)

if find_spec("clickhouse_connect") is not None:
    from loom.stores.clickhouse import registry as clickhouse_registry
else:
    clickhouse_registry = None

__all__ = ["event_loops"]


class PaymentsProject(Protocol):
    def __call__(self, **services: list[str]) -> Project: ...


class PaymentsApp(Protocol):
    def __call__(self, runtime: Runtime[object]) -> object: ...


class ConfigFile:
    def __init__(self, path: Path) -> None:
        self._path = path

    def __call__(self, document: Mapping[str, object]) -> str:
        self._path.write_text(yaml.safe_dump(document), encoding="utf-8")
        return str(self._path)


@pytest.fixture
def write_config(tmp_path: Path) -> WriteConfig:
    """Write a configuration document as ``app.yaml`` under ``tmp_path``."""
    return ConfigFile(tmp_path / "app.yaml")


@pytest.fixture
def lambda_with() -> Callable[[dict[str, object]], dict[str, dict[str, object]]]:
    """Build the configuration for a Lambda with one declared service."""

    def document(service: dict[str, object]) -> dict[str, dict[str, object]]:
        return {
            "app": {"name": "acme", "entry": "lambda"},
            "services": {"public": service},
        }

    return document


@pytest.fixture
def boundary_http_config(fixture_project: ProjectFactory) -> Path:
    """Write a discoverable HTTP interface served by one Lambda function."""
    config = Path(fixture_project())
    with config.open("a", encoding="utf-8") as file:
        file.write(
            "\nservices:\n"
            "  public:\n"
            "    runtime: {kind: lambda}\n"
            "    trigger:\n"
            "      source: http\n"
            "      interfaces: [ConfigPingInterface]\n"
        )
    return config


class LoopErrors(list[dict[str, object]]):
    def record(self, loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
        del loop
        self.append(context)


@pytest_asyncio.fixture
async def loop_errors() -> AsyncIterator[list[dict[str, object]]]:
    """Capture loop exception reports and restore the previous handler."""
    loop = asyncio.get_running_loop()
    handler = loop.get_exception_handler()
    reported = LoopErrors()
    loop.set_exception_handler(reported.record)
    try:
        yield reported
    finally:
        loop.set_exception_handler(handler)


class ArchivedRecord(BaseModel):
    __tablename__ = "archived_records"
    __store__ = "archive"

    id: int = ColumnField(primary_key=True)


class Archive(RestInterface[ArchivedRecord]):
    prefix = "/archive"
    auto = True


class ArchiveProject:
    def __init__(self, package: str) -> None:
        self._app = {"name": "archive", "packages": [package]}

    def __call__(self, archive: Mapping[str, object]) -> Project:
        stores = {"archive": dict(archive)} if archive else {}
        return composition_project(
            ConfigContext.from_dict(
                {"app": self._app, "stores": {"default": SQLITE_STORE, **stores}}
            )
        )


@pytest.fixture
def generated_catalog_project(scanned_package: ScanPackage) -> ArchiveProject:
    """Discover an auto interface whose model belongs to the archive store."""
    return ArchiveProject(scanned_package(ArchivedRecord, Archive))


_CATALOGUE_SOURCE = """\
from loom.core.command import Command
from loom.core.job.job import Job
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository.query import QuerySpec
from loom.core.use_case.invoker import ApplicationInvoker
from loom.core.use_case.keys import use_case_key
from loom.core.use_case.markers import Input
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute

from catalogue_extra import ArchiveOrders


class Order(BaseModel):
    __tablename__ = "catalogue_orders"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    total: int = ColumnField()


class Customer(BaseModel):
    __tablename__ = "catalogue_customers"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=40)


class Product(BaseModel):
    __tablename__ = "catalogue_products"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=40)


class NewProduct(Command, frozen=True):
    name: str


class Note(Command, frozen=True):
    text: str


class CountOrders(UseCase[Order, int]):
    read_only = True

    async def execute(self) -> int:
        return 0


class Ping(UseCase[object, str]):
    async def execute(self) -> str:
        return "pong"


@use_case_key("catalogue-stock")
class StockProduct(UseCase[Product, Product]):
    async def execute(self, cmd: NewProduct = Input()) -> Product:
        return await self.main_repo.create(cmd)


class Orders(RestInterface[Order]):
    prefix = "/orders"
    routes = (
        RestRoute(use_case=CountOrders, method="GET", path="/count"),
        RestRoute(use_case=ArchiveOrders, method="POST", path="/archive"),
    )


class Customers(RestInterface[Customer]):
    prefix = "/customers"
    auto = True


class Products(RestInterface[Product]):
    prefix = "/products"
    auto = True
    include = ("list", "get")


class NoteJob(Job[None]):
    async def execute(self, note: Note = Input()) -> None:
        return None


@use_case_key("catalogue-tally")
class TallyJob(Job[int]):
    def __init__(self, app: ApplicationInvoker) -> None:
        self._app = app

    async def execute(self) -> int:
        params = {"query": QuerySpec(), "profile": "default"}
        page = await self._app.invoke_name("product:list", params=params)
        return len(page.items)
"""

_CATALOGUE_EXTRA_SOURCE = """\
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.keys import use_case_key
from loom.core.use_case.use_case import UseCase


class Supplier(BaseModel):
    __tablename__ = "catalogue_suppliers"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=40)


@use_case_key("catalogue-archive")
class ArchiveOrders(UseCase[object, int]):
    async def execute(self) -> int:
        return 0
"""


class CatalogueClients:
    def __init__(self, config: str, installed: InstalledEntryPoints) -> None:
        self._config = config
        self._installed = installed
        self._clients: list[LambdaTestClient] = []

    def mount(self, service: str) -> LambdaTestClient:
        client = LambdaTestClient(
            self._config, service=service, environment="test", installed=self._installed
        )
        self._clients.append(client)
        return client

    def close(self) -> None:
        for client in self._clients:
            client.close()


@pytest.fixture
def mount_service(
    catalogue_config: str, installed: InstalledEntryPoints
) -> Iterator[Callable[[str], LambdaTestClient]]:
    """Serve one HTTP service of the catalogue through its client; close each after the test."""
    clients = CatalogueClients(catalogue_config, installed)
    yield clients.mount
    clients.close()


class CodePathRegistration:
    def __init__(self, config: str) -> None:
        self._config = config

    def install(self, entry: EntryPoint) -> str:
        dist_info = Path(self._config).parent / f"acme_{entry.name}-0.1.0.dist-info"
        dist_info.mkdir()
        (dist_info / "METADATA").write_text(
            f"Metadata-Version: 2.1\nName: acme-{entry.name}\nVersion: 0.1.0\n"
        )
        (dist_info / "entry_points.txt").write_text(
            f"[{entry.group}]\n{entry.name} = {entry.value}\n"
        )
        return self._config


@pytest.fixture
def register_in_code_path(monkeypatch: pytest.MonkeyPatch) -> type[CodePathRegistration]:
    """Register an entry in the project's code directory and restore its import path."""
    monkeypatch.setattr(sys, "path", list(sys.path))
    return CodePathRegistration


@pytest.fixture
def billing_in_the_code_path(
    fixture_project: ProjectFactory, register_in_code_path: type[CodePathRegistration]
) -> str:
    """The configuration of a project declaring ``billing``, whose code registers its check set."""
    config = fixture_project(sections={"billing": {"gateway": "sandbox"}})
    return register_in_code_path(config).install(BILLING)


@pytest.fixture
def ledger_in_the_code_path(
    fixture_project: ProjectFactory, register_in_code_path: type[CodePathRegistration]
) -> str:
    """The configuration of a project whose code registers the plugin of its ``ledger`` store."""
    stores = {"default": SQLITE_STORE, "ledger": {"backend": "fake"}}
    return register_in_code_path(fixture_project(sections={"stores": stores})).install(FAKE)


@pytest.fixture
def without_drivers(installed: InstalledEntryPoints) -> InstalledEntryPoints:
    """The environment, where no built-in store kind but ``none`` and ``dynamodb`` imports."""
    return installed.with_entries(*WITHOUT_ITS_DRIVER.values())


@pytest.fixture
def catalogue_config(tmp_path: Path, write_package: PackageWriter) -> str:
    """The configuration of an application whose compositions all read the same declarations.

    Orders writes two routes, ``/orders/archive`` disabled, whose use case
    lives outside ``app.packages``; Customers generates every operation and has
    its list disabled, Products generates only list and get, ``ping`` is
    declared in YAML, and so is ``suppliers``, generating only list over a model
    outside ``app.packages``. ``catalogue-stock`` is a keyed use case no route
    serves, and two jobs are discovered. Lambda declares one HTTP service per
    grouping, a ``jobs`` service, an event service and a schedule service.
    """
    write_package("catalogue_extra", {"__init__.py": _CATALOGUE_EXTRA_SOURCE})
    write_package("catalogue_app", {"__init__.py": _CATALOGUE_SOURCE})
    document = {
        "app": {
            "name": "catalogue",
            "packages": ["catalogue_app"],
            "job_service": "inline",
            "rest": {
                "disable_routes": [
                    {"method": "GET", "path": "/customers/"},
                    {"method": "POST", "path": "/orders/archive"},
                ],
                "interfaces": {
                    "ping": {
                        "prefix": "/ping",
                        "routes": [
                            {"use_case": "catalogue_app:Ping", "method": "GET", "path": "/"}
                        ],
                    },
                    "suppliers": {
                        "prefix": "/suppliers",
                        "auto": True,
                        "model": "catalogue_extra:Supplier",
                        "include": ["list"],
                    },
                },
            },
        },
        "stores": {
            "default": {
                "backend": "sqlalchemy",
                "url": f"sqlite+aiosqlite:///{tmp_path / 'catalogue.db'}",
            }
        },
        "celery": {"broker_url": "memory://", "result_backend": "cache+memory://"},
        "services": {
            "orders": lambda_service(
                {"source": "http", "interfaces": ["Orders"]}, stores=["default"]
            ),
            "catalogue": lambda_service(
                {
                    "source": "http",
                    "interfaces": ["Customers", "Products", "ping", "suppliers"],
                },
                stores=["default"],
            ),
            "worker": lambda_service(jobs_trigger(), stores=["default"]),
            "notify": lambda_service(
                {
                    "source": "eventbridge",
                    "job": "NoteJob",
                    "identity": {"subject": "catalogue-system"},
                }
            ),
            "nightly": lambda_service(
                {
                    "source": "schedule",
                    "job": "NoteJob",
                    "identity": {"subject": "catalogue-system"},
                }
            ),
        },
        **jobs_queue(),
    }
    config = tmp_path / "app.yaml"
    config.write_text(yaml.safe_dump(document), encoding="utf-8")
    return str(config)


@pytest.fixture
def catalogue_project(catalogue_config: str, installed: InstalledEntryPoints) -> Project:
    """The catalogue application, loaded once for the test."""
    return Project.load(catalogue_config, environment="test", installed=installed)


@pytest.fixture
def catalogue_app(catalogue_project: Project) -> ModuleType:
    """The ``catalogue_app`` package the catalogue application scans, to reach its models."""
    del catalogue_project
    return importlib.import_module("catalogue_app")


class ClickHouseProbe(NamedTuple):
    application: Application
    driver: RecordingClientFactory


class ClickHouseProbeFactory:
    def __init__(self, directory: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self._directory = directory
        self._monkeypatch = monkeypatch

    def __call__(self, *clients: FakeClickHouseClient) -> ClickHouseProbe:
        driver = RecordingClientFactory(*clients)
        self._monkeypatch.setattr(clickhouse_registry, "create_driver_client", driver)
        connection = {
            "backend": "clickhouse",
            "url": DEFAULT_URL,
            "allowed_roles": list(DEFAULT_ROLES),
            "default_role": DEFAULT_ROLES[0],
        }
        project = composition_project(
            ConfigContext.from_dict(
                {"app": {"name": "sql"}, "sql": {"connections": {"analytics": connection}}}
            ),
            code_path=self._directory,
            config_root=self._directory,
        )
        return ClickHouseProbe(project.compose(AcmeProbeAdapter()), driver)


@pytest.fixture
def probe_application(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ClickHouseProbeFactory:
    """Install a recording ClickHouse driver serving *clients*, then compose the application."""
    if clickhouse_registry is None:
        pytest.skip("ClickHouse driver is required")
    return ClickHouseProbeFactory(tmp_path, monkeypatch)


class StoreWorkerProject:
    def __init__(self, app: AppConfig) -> None:
        self._app = app

    def __call__(self, stores: dict[str, Any]) -> Project:
        return composition_project(
            ConfigContext.from_dict({"stores": stores, "celery": BROKER}), app=self._app
        )


@pytest.fixture
def store_worker_project() -> StoreWorkerProject:
    return StoreWorkerProject(make(AppConfig, name="worker"))


@pytest.fixture
def worker_project(tmp_path: Path) -> Project:
    """Provide a worker project configured for SQS jobs and a DynamoDB store."""
    config = {
        "celery": BROKER,
        "sqs": {
            "queues": {
                "default": {"url": "https://sqs.eu-west-1.amazonaws.com/123456789012/default"}
            }
        },
        "stores": {"default": {"backend": "dynamodb", "region": "eu-west-1", "table": "t"}},
    }
    return composition_project(
        ConfigContext.from_dict(config),
        app=make(AppConfig, name="worker", job_service="sqs"),
        code_path=tmp_path,
        config_root=tmp_path,
    )


class RecordingStores(NamedTuple):
    installed: InstalledEntryPoints
    contexts: list[StorePluginContext]


@pytest.fixture
def recording_stores(installed: InstalledEntryPoints) -> Iterator[RecordingStores]:
    yield RecordingStores(installed.with_entries(*RECORDING_STORE_ENTRIES), STORE_CONTEXTS)
    STORE_CONTEXTS.clear()


@pytest.fixture
def cursor_project(recording_stores: RecordingStores) -> Project:
    return composition_project(
        ConfigContext.from_dict({}),
        app=make(AppConfig, name="notes"),
        installed=recording_stores.installed,
    )


@pytest.fixture
def cursor_recipe(cursor_project: Project) -> Recipe:
    return Serving(StoreAccount).recipe(cursor_project)


class PerStoreProject:
    def __init__(self, directory: Path) -> None:
        self.databases = directory / "default.db", directory / "ledger.db"

    def __call__(
        self, *, second: str = LEDGER, installed: InstalledEntryPoints | None = None
    ) -> Project:
        default, other = self.databases
        stores = {
            "default": {"backend": "sqlalchemy", "url": f"sqlite+aiosqlite:///{default}"},
            second: {"backend": "sqlalchemy", "url": f"sqlite+aiosqlite:///{other}"},
            "settings": {"cursors": {"signing": "ephemeral"}},
        }
        ctx = ConfigContext.from_dict({"stores": stores})
        return composition_project(ctx, app=make(AppConfig, name="ledger"), installed=installed)


@pytest.fixture
def per_store_project(tmp_path: Path) -> PerStoreProject:
    return PerStoreProject(tmp_path)


@pytest.fixture
def application(per_store_project: PerStoreProject) -> Application:
    return per_store_project().compose(PerStoreRuntime())


class RestStoreProject:
    def __init__(self, package: str) -> None:
        self._app = make(AppConfig, name="ledger", packages=[package])

    def __call__(self, stores: dict[str, Any]) -> Project:
        ctx = ConfigContext.from_dict(
            {"stores": {**stores, "settings": {"cursors": {"signing": "ephemeral"}}}}
        )
        return composition_project(ctx, app=self._app)


@pytest.fixture
def rest_store_project(scanned_package: ScanPackage) -> RestStoreProject:
    return RestStoreProject(scanned_package(AcmeLedgerStoreEntry, LedgerEntries))


@pytest.fixture
def audit_project(tmp_path: Path) -> Project:
    stores = {
        "default": {"backend": "none"},
        "audit": {"backend": "sqlalchemy", "url": f"sqlite+aiosqlite:///{tmp_path / 'audit.db'}"},
        "ledger": {"backend": "sqlalchemy", "url": f"sqlite+aiosqlite:///{tmp_path / 'ledger.db'}"},
        "settings": {"cursors": {"signing": "ephemeral"}},
    }
    return composition_project(
        ConfigContext.from_dict({"stores": stores}), app=make(AppConfig, name="audit")
    )


@pytest.fixture
def authz_project(fixture_project: ProjectFactory, installed: InstalledEntryPoints) -> Project:
    return Project.load(fixture_project(), environment="test", installed=installed)


@pytest.fixture
def project_with_authz() -> Callable[[Project, object], Project]:
    """Build a fresh project with the supplied object or factory entry."""

    def with_authz(project: Project, target: object) -> Project:
        return replace(project, installed=LoadedEntryPoint.with_authz(project.installed, target))

    return with_authz


@pytest.fixture
def payments_project(catalogue_config: str, installed: InstalledEntryPoints) -> PaymentsProject:
    """The catalogue application, whose ``payments`` key only the ``worker`` service lists."""
    path = Path(catalogue_config)
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["secrets"] = {"payment_api_key": {"value": "local-key"}}
    document["payments"] = {"api_key": "${secrets:payment_api_key}", "timeout_s": 5}
    document["services"]["worker"]["secrets"] = ["payment_api_key"]

    def load(**services: list[str]) -> Project:
        for name, secrets in services.items():
            document["services"][name]["secrets"] = secrets
        path.write_text(yaml.safe_dump(document), encoding="utf-8")
        return Project.load(catalogue_config, environment="test", installed=installed)

    return load


@pytest.fixture
def project_named_by_secret(
    catalogue_config: str, installed: InstalledEntryPoints
) -> Callable[[], Project]:
    """Load the catalogue application, whose ``app.name`` reads a secret ``worker`` opens."""
    path = Path(catalogue_config)
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["secrets"] = {"payment_api_key": {"value": "local-key"}}
    document["app"]["name"] = "${secrets:payment_api_key}"
    document["services"]["worker"]["secrets"] = ["payment_api_key"]
    path.write_text(yaml.safe_dump(document), encoding="utf-8")

    def load() -> Project:
        return Project.load(catalogue_config, environment="test", installed=installed)

    return load


class DeployedPayments:
    """The catalogue application in a deployed environment, its payment key kept in moto's SSM.

    Only ``worker`` lists the key; every client built is recorded on ``island``.
    """

    def __init__(self, catalogue_config: str, installed: InstalledEntryPoints) -> None:
        self._config = catalogue_config
        self._installed = installed
        self.island = FakeAwsIsland(make_client=lambda service, _config: moto_client(service))

    def keep_key(self) -> None:
        """Store the payment key in SSM, where the configuration says it is kept."""
        moto_client("ssm").put_parameter(
            Name="/catalogue/payment-api-key", Value="ssm-key", Type="SecureString"
        )

    def load(self, environment: str = "development") -> Project:
        """Load the application in *environment*, by default ``development``, a deployed one."""
        path = Path(self._config)
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        document["secrets"] = {"payment_api_key": {"ssm": "/catalogue/payment-api-key"}}
        document["payments"] = {"api_key": "${secrets:payment_api_key}", "timeout_s": 5}
        document["services"]["worker"]["secrets"] = ["payment_api_key"]
        path.write_text(yaml.safe_dump(document), encoding="utf-8")
        return Project.load(self._config, environment=environment, installed=self._installed)


@pytest.fixture
def deployed_payments(
    catalogue_config: str,
    installed: InstalledEntryPoints,
    mocked_aws: None,
    monkeypatch: pytest.MonkeyPatch,
) -> DeployedPayments:
    del mocked_aws
    deployed = DeployedPayments(catalogue_config, installed)
    deployed.island.install(monkeypatch)
    return deployed


@pytest.fixture
def pushgateway_project(
    catalogue_config: str,
    installed: InstalledEntryPoints,
    mocked_aws: None,
    monkeypatch: pytest.MonkeyPatch,
) -> Project:
    """The catalogue application pushing metrics to a URL in SSM that only ``worker`` opens.

    Loaded serving no service, so every secret opens and the URL is fetched.
    """
    del mocked_aws
    moto_client("ssm").put_parameter(
        Name="/catalogue/pushgateway-url", Value="http://push.example:9091", Type="SecureString"
    )
    FakeAwsIsland(make_client=lambda service, _config: moto_client(service)).install(monkeypatch)
    path = Path(catalogue_config)
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["secrets"] = {"pushgateway_url": {"ssm": "/catalogue/pushgateway-url"}}
    document["observability"] = {
        "prometheus": {"enabled": True, "pushgateway_url": "${secrets:pushgateway_url}"}
    }
    document["services"]["worker"]["secrets"] = ["pushgateway_url"]
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return Project.load(catalogue_config, environment="test", installed=installed)


@pytest.fixture
def payments_app(catalogue_config: str, installed: InstalledEntryPoints) -> PaymentsApp:
    """``create_app`` on the catalogue application, whose ``app.name`` only ``worker`` opens."""
    path = Path(catalogue_config)
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["secrets"] = {"payment_api_key": {"value": "local-key"}}
    document["app"]["name"] = "${secrets:payment_api_key}"
    document["services"]["worker"]["secrets"] = ["payment_api_key"]
    path.write_text(yaml.safe_dump(document), encoding="utf-8")

    def create(runtime: Runtime[object]) -> object:
        return create_app(
            catalogue_config, runtime=runtime, environment="test", installed=installed
        )

    return create
