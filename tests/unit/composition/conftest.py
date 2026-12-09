"""Fixtures shared by the tests that compose an application."""

from __future__ import annotations

import asyncio
import sys
import types
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from pathlib import Path

import pytest
import pytest_asyncio
import yaml

from loom.composition import Project
from loom.core.config import ConfigContext
from loom.core.model import BaseModel, ColumnField
from loom.rest.model import RestInterface
from loom.testing import LambdaTestClient
from tests.helpers.composition import (
    ProjectFactory,
    application_openings,
    composition_project,
    fixture_project,
)
from tests.helpers.lambda_jobs import jobs_queue, jobs_trigger
from tests.helpers.loops import event_loops
from tests.helpers.package_writer import PackageWriter

__all__ = ["application_openings", "event_loops", "fixture_project"]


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
    routes = (RestRoute(use_case=CountOrders, method="GET", path="/count"),)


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


@pytest.fixture
def mount_function(catalogue_config: str) -> Iterator[Callable[[str], LambdaTestClient]]:
    """Serve one HTTP function of the catalogue through its client; close each after the test."""
    clients: list[LambdaTestClient] = []

    def mount(function: str) -> LambdaTestClient:
        clients.append(LambdaTestClient(catalogue_config, function=function, environment="test"))
        return clients[-1]

    yield mount
    for client in clients:
        client.close()


@pytest.fixture
def catalogue_config(tmp_path: Path, write_package: PackageWriter) -> str:
    """The configuration of an application whose compositions all read the same declarations.

    Orders writes its route, Customers generates every operation and has its
    list disabled, Products generates only list and get, ``ping`` is declared
    in YAML, ``catalogue-stock`` is a keyed use case no route serves, and two
    jobs are discovered. Lambda declares one HTTP function per grouping, a
    ``jobs`` function and an event function.
    """
    write_package("catalogue_app", {"__init__.py": _CATALOGUE_SOURCE})
    document = {
        "app": {
            "name": "catalogue",
            "packages": ["catalogue_app"],
            "job_service": "inline",
            "rest": {
                "disable_routes": [{"method": "GET", "path": "/customers/"}],
                "interfaces": {
                    "ping": {
                        "prefix": "/ping",
                        "routes": [
                            {"use_case": "catalogue_app:Ping", "method": "GET", "path": "/"}
                        ],
                    }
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
                    "trigger": {"source": "http", "interfaces": ["Customers", "Products", "ping"]}
                },
                "worker": {"trigger": jobs_trigger()},
                "notify": {
                    "trigger": {
                        "source": "eventbridge",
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
def catalogue_project(catalogue_config: str) -> Project:
    """The catalogue application, loaded once for the test."""
    return Project.load(catalogue_config, environment="test")
