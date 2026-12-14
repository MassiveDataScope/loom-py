"""Fixtures shared by the tests that compose an application."""

from __future__ import annotations

import asyncio
import importlib
import sys
import types
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from importlib.metadata import EntryPoint
from pathlib import Path
from types import ModuleType
from typing import Any, NamedTuple, Protocol

import pytest
import pytest_asyncio
import yaml

from loom.composition import AppConfig, Application, Project, Recipe
from loom.core.config import ConfigContext
from loom.core.model import BaseModel, ColumnField
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores import StorePluginContext
from loom.rest.model import RestInterface
from loom.testing import LambdaTestClient, make
from tests.helpers.composition import (
    SQLITE_STORE,
    ProjectFactory,
    Serving,
    WriteConfig,
    composition_project,
)
from tests.helpers.deploy_checks import BILLING
from tests.helpers.lambda_jobs import jobs_queue, jobs_trigger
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

__all__ = ["event_loops"]


@pytest.fixture
def write_config(tmp_path: Path) -> WriteConfig:
    """Write a configuration document as ``app.yaml`` under ``tmp_path``."""

    def write(document: Mapping[str, object]) -> str:
        path = tmp_path / "app.yaml"
        path.write_text(yaml.safe_dump(document), encoding="utf-8")
        return str(path)

    return write


@pytest.fixture
def boundary_http_config(fixture_project: ProjectFactory) -> Path:
    """Write a discoverable HTTP interface served by one Lambda function."""
    config = Path(fixture_project())
    with config.open("a", encoding="utf-8") as file:
        file.write(
            "\nlambda:\n"
            "  handler: entry.handler\n"
            "  functions:\n"
            "    public:\n"
            "      trigger:\n"
            "        source: http\n"
            "        interfaces: [ConfigPingInterface]\n"
        )
    return config


@pytest_asyncio.fixture
async def loop_errors() -> AsyncIterator[list[dict[str, object]]]:
    """Capture loop exception reports and restore the previous handler."""
    loop = asyncio.get_running_loop()
    handler = loop.get_exception_handler()
    reported: list[dict[str, object]] = []
    loop.set_exception_handler(lambda _, context: reported.append(context))
    try:
        yield reported
    finally:
        loop.set_exception_handler(handler)


@pytest.fixture
def generated_catalog_project(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[Mapping[str, object]], Project]:
    """Discover an auto interface whose model belongs to the archive store."""

    class ArchivedRecord(BaseModel):
        __tablename__ = "archived_records"
        __store__ = "archive"

        id: int = ColumnField(primary_key=True)

    class Archive(RestInterface[ArchivedRecord]):
        prefix = "/archive"
        auto = True

    package = "_generated_catalog_scan"
    module = types.ModuleType(__name__)
    module.ArchivedRecord = ArchivedRecord
    module.Archive = Archive
    monkeypatch.setitem(sys.modules, package, module)

    def project(archive: Mapping[str, object]) -> Project:
        stores = {"archive": dict(archive)} if archive else {}
        return composition_project(
            ConfigContext.from_dict(
                {
                    "app": {"name": "archive", "packages": [package]},
                    "stores": {
                        "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"},
                        **stores,
                    },
                }
            )
        )

    return project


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


@pytest.fixture
def mount_function(
    catalogue_config: str, installed: InstalledEntryPoints
) -> Iterator[Callable[[str], LambdaTestClient]]:
    """Serve one HTTP function of the catalogue through its client; close each after the test."""
    clients: list[LambdaTestClient] = []

    def mount(function: str) -> LambdaTestClient:
        clients.append(
            LambdaTestClient(
                catalogue_config, function=function, environment="test", installed=installed
            )
        )
        return clients[-1]

    yield mount
    for client in clients:
        client.close()


class RegisterInCodePath(Protocol):
    """The ``register_in_code_path`` fixture."""

    def __call__(self, config: str, entry: EntryPoint) -> str: ...


@pytest.fixture
def register_in_code_path(monkeypatch: pytest.MonkeyPatch) -> RegisterInCodePath:
    """Register *entry* in the code directory of the project of *config*, and return *config*.

    The code directory holds the ``.dist-info`` that registers the entry. Loading
    the project puts that directory on ``sys.path``, which is restored after the test.
    """
    monkeypatch.setattr(sys, "path", list(sys.path))

    def register(config: str, entry: EntryPoint) -> str:
        dist_info = Path(config).parent / f"acme_{entry.name}-0.1.0.dist-info"
        dist_info.mkdir()
        (dist_info / "METADATA").write_text(
            f"Metadata-Version: 2.1\nName: acme-{entry.name}\nVersion: 0.1.0\n"
        )
        (dist_info / "entry_points.txt").write_text(
            f"[{entry.group}]\n{entry.name} = {entry.value}\n"
        )
        return config

    return register


@pytest.fixture
def billing_in_the_code_path(
    fixture_project: ProjectFactory, register_in_code_path: RegisterInCodePath
) -> str:
    """The configuration of a project declaring ``billing``, whose code registers its check set."""
    config = fixture_project(sections={"billing": {"gateway": "sandbox"}})
    return register_in_code_path(config, BILLING)


@pytest.fixture
def ledger_in_the_code_path(
    fixture_project: ProjectFactory, register_in_code_path: RegisterInCodePath
) -> str:
    """The configuration of a project whose code registers the plugin of its ``ledger`` store."""
    stores = {"default": SQLITE_STORE, "ledger": {"backend": "fake"}}
    return register_in_code_path(fixture_project(sections={"stores": stores}), FAKE)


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
    serves, and two jobs are discovered. Lambda declares one HTTP function per
    grouping, a ``jobs`` function, an event function and a schedule function.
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
        "lambda": {
            "handler": "entry.handler",
            "functions": {
                "orders": {"trigger": {"source": "http", "interfaces": ["Orders"]}},
                "catalogue": {
                    "trigger": {
                        "source": "http",
                        "interfaces": ["Customers", "Products", "ping", "suppliers"],
                    }
                },
                "worker": {"trigger": jobs_trigger()},
                "notify": {
                    "trigger": {
                        "source": "eventbridge",
                        "job": "NoteJob",
                        "identity": {"subject": "catalogue-system"},
                    }
                },
                "nightly": {
                    "trigger": {
                        "source": "schedule",
                        "job": "NoteJob",
                        "identity": {"subject": "catalogue-system"},
                    }
                },
            },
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


class ClickHouseProbeFactory(Protocol):
    def __call__(self, *clients: FakeClickHouseClient) -> ClickHouseProbe: ...


@pytest.fixture
def probe_application(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ClickHouseProbeFactory:
    """Install a recording ClickHouse driver serving *clients*, then compose the application."""
    from loom.stores.clickhouse import registry as clickhouse_registry

    connection = {
        "backend": "clickhouse",
        "url": DEFAULT_URL,
        "allowed_roles": list(DEFAULT_ROLES),
        "default_role": DEFAULT_ROLES[0],
    }

    def build(*clients: FakeClickHouseClient) -> ClickHouseProbe:
        driver = RecordingClientFactory(*clients)
        monkeypatch.setattr(clickhouse_registry, "create_driver_client", driver)
        project = composition_project(
            ConfigContext.from_dict(
                {"app": {"name": "sql"}, "sql": {"connections": {"analytics": connection}}}
            ),
            code_path=tmp_path,
            config_root=tmp_path,
        )
        return ClickHouseProbe(project.compose(AcmeProbeAdapter()), driver)

    return build


class StoreWorkerProject(Protocol):
    def __call__(self, stores: dict[str, Any]) -> Project: ...


@pytest.fixture
def store_worker_project() -> StoreWorkerProject:
    from tests.helpers.jobs import BROKER

    def build(stores: dict[str, Any]) -> Project:
        return composition_project(
            ConfigContext.from_dict({"stores": stores, "celery": BROKER}),
            app=make(AppConfig, name="worker"),
        )

    return build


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
