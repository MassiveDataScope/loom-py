"""One contract application served by FastAPI and by Lambda, behind the same client interface."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from copy import deepcopy
from pathlib import Path
from typing import Unpack, cast

import pytest
import yaml
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.composition import Project, Recipe, create_app
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.testing import HttpTestHarness, make
from tests.helpers.aws import REGION, build_moto_client
from tests.helpers.composition import application_openings
from tests.helpers.dynamodb import MotoTable
from tests.unit.serverless.aws.lambda_.http._clients import (
    Client,
    LambdaProject,
    driven_by,
    lambda_client,
)
from tests.unit.serverless.aws.lambda_.http._contract_app import write_contract_project
from tests.unit.serverless.aws.lambda_.http.doubles import (
    REST_DEFAULTS,
    ContractOptions,
    ContractProject,
    DefaultsCase,
    MiddlewareA,
    MiddlewareB,
    NamedProject,
    OpenLambda,
    OpenNamedProject,
    RecordingMiddleware,
    Serve,
    ServeOptions,
)

__all__ = ["application_openings"]


@pytest.fixture(scope="module")
def contract_project(tmp_path_factory: pytest.TempPathFactory) -> ContractProject:
    """Write the contract project under a fresh module name; return its config path."""

    def write(**options: Unpack[ContractOptions]) -> str:
        return write_contract_project(tmp_path_factory.mktemp("contract"), **options)

    return write


@pytest.fixture(scope="module")
def contract_config(contract_project: ContractProject) -> str:
    """One configuration and one codebase, served by both adapters."""
    return contract_project()


@pytest.fixture(scope="module")
def open_http() -> Iterator[Callable[[str, str], Client]]:
    """Open and close real clients with the adapter selected as in deployment."""
    with ExitStack() as stack:

        def open_client(entry: str, config: str) -> Client:
            with pytest.MonkeyPatch.context() as env:
                env.setenv("LOOM__APP__ENTRY", entry)
                app = create_app(config, environment="test")
            if isinstance(app, FastAPI):
                return driven_by(stack.enter_context(TestClient(app)))
            assert isinstance(app, LambdaHTTPHandler)
            stack.callback(app.close)
            return lambda_client(app)

        yield open_client


@pytest.fixture(scope="module")
def fastapi_served(contract_config: str, open_http: Callable[[str, str], Client]) -> Client:
    return open_http("fastapi", contract_config)


@pytest.fixture(scope="module")
def lambda_served(contract_config: str, open_http: Callable[[str, str], Client]) -> Client:
    return open_http("lambda", contract_config)


@pytest.fixture(params=["fastapi_served", "lambda_served"], ids=["fastapi", "lambda"])
def served(request: pytest.FixtureRequest) -> Client:
    """The contract application, served by each adapter in turn."""
    return cast(Client, request.getfixturevalue(request.param))


@pytest.fixture
def open_lambda(contract_project: ContractProject) -> Iterator[OpenLambda]:
    """Open contract projects on Lambda handlers of their own, closed after the test."""
    opened: list[LambdaHTTPHandler] = []

    def open_project(**options: Unpack[ContractOptions]) -> LambdaProject:
        config = contract_project(**options)
        handler = cast(
            LambdaHTTPHandler, create_app(config, runtime=LambdaRuntime(), environment="test")
        )
        opened.append(handler)
        return LambdaProject(config, handler)

    yield open_project
    for handler in opened:
        handler.close()


@pytest.fixture
def lambda_project(open_lambda: OpenLambda) -> LambdaProject:
    """The contract project on a Lambda handler of its own, closed after the test."""
    return open_lambda()


@pytest.fixture
def project(contract_project: ContractProject) -> OpenNamedProject:
    """Write the contract project with *entry* and *functions*."""

    def open_project(entry: str, functions: Mapping[str, object]) -> NamedProject:
        path = Path(contract_project())
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
        config["app"]["entry"] = entry
        config["lambda"] = {"functions": deepcopy(dict(functions))}
        return NamedProject(config, path)

    return open_project


@pytest.fixture
def serve() -> Iterator[Serve]:
    """Compose from configuration alone; close every handler after the test."""
    closes: list[Callable[[], None]] = []

    def compose(path: str, **options: Unpack[ServeOptions]) -> object:
        options.setdefault("environment", "test")
        handler = create_app(path, **options)
        close = getattr(handler, "close", None)
        if close is not None:
            closes.append(close)
        return handler

    yield compose
    for close in closes:
        close()


@pytest.fixture(
    params=[
        "auto = True",
        'routes = (make(RestRoute, use_case=GeneratedCrud(Record).use_cases()["list"], '
        'method="GET", path="/"),)',
    ],
    ids=["auto-sibling", "manual-list-sibling"],
)
def dynamodb_sibling_project(
    tmp_path: Path, mocked_aws: None, request: pytest.FixtureRequest
) -> str:
    """Write a DynamoDB app with two functions; the sibling's interface lists the model."""
    table = MotoTable.create(build_moto_client("dynamodb"), "records")
    table.client.put_item(TableName=table.name, Item={"id": {"N": "12"}, "name": {"S": "Sample"}})
    module = f"lambda_records_{tmp_path.name}"
    package = tmp_path / module
    package.mkdir()
    (package / "__init__.py").write_text(
        f"""from loom.core.model import BaseModel, ColumnField
from loom.rest.autocrud import GeneratedCrud
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make


class Record(BaseModel):
    __tablename__ = {table.name!r}
    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=50)


class Records(RestInterface[Record]):
    prefix = "/records"
    auto = True
    include = ("get",)


class Others(RestInterface[Record]):
    prefix = "/others"
    {request.param}
""",
        encoding="utf-8",
    )
    config = {
        "app": {"name": "records", "entry": "records", "code_path": ".", "packages": [module]},
        "stores": {
            "default": {"backend": "dynamodb", "region": REGION, "table": table.name},
            "settings": {"cursors": {"signing": "ephemeral"}},
        },
        "lambda": {
            "handler": "entry.handler",
            "functions": {
                name: {"trigger": {"source": "http", "interfaces": [interface]}}
                for name, interface in (("records", "Records"), ("others", "Others"))
            },
        },
    }
    path = tmp_path / "app.yaml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return str(path)


@pytest.fixture(scope="module")
def defaults_path(tmp_path_factory: pytest.TempPathFactory) -> str:
    case = make(DefaultsCase, defaults=REST_DEFAULTS, interfaces=("items", "local"))
    return case.write(tmp_path_factory.mktemp("defaults"))


@pytest.fixture(scope="module")
def fastapi_defaults(defaults_path: str, open_http: Callable[[str, str], Client]) -> Client:
    return open_http("fastapi", defaults_path)


@pytest.fixture(scope="module")
def lambda_defaults(defaults_path: str, open_http: Callable[[str, str], Client]) -> Client:
    return open_http("lambda", defaults_path)


@pytest.fixture(
    scope="module",
    params=["fastapi_defaults", "lambda_defaults"],
    ids=["fastapi", "lambda"],
)
def defaults_served(request: pytest.FixtureRequest) -> Client:
    return cast(Client, request.getfixturevalue(request.param))


@pytest.fixture
def defaults_config(tmp_path: Path, request: pytest.FixtureRequest) -> str:
    return cast(DefaultsCase, request.param).write(tmp_path)


@pytest.fixture
def middleware_recording() -> type[RecordingMiddleware]:
    RecordingMiddleware.events.clear()
    RecordingMiddleware.constructed.clear()
    return RecordingMiddleware


@pytest.fixture
def middleware_config(contract_project: ContractProject) -> Callable[[Sequence[str]], str]:
    def write(references: Sequence[str]) -> str:
        path = Path(contract_project())
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
        config["app"]["rest"]["middleware"] = list(references)
        path.write_text(yaml.safe_dump(config), encoding="utf-8")
        return str(path)

    return write


@pytest.fixture(params=["fastapi", "lambda"])
def middleware_served(
    request: pytest.FixtureRequest,
    open_http: Callable[[str, str], Client],
    middleware_config: Callable[[Sequence[str]], str],
) -> Client:
    config = middleware_config((MiddlewareA.reference(), MiddlewareB.reference()))
    return open_http(request.param, config)


@pytest.fixture
def direct_middleware_client() -> Client:
    return driven_by(
        HttpTestHarness().build_app(interfaces=[], middleware=[MiddlewareA, MiddlewareB])
    )


@pytest.fixture
def lambda_recipe(contract_project: ContractProject) -> Recipe:
    project = Project.load(
        contract_project(),
        config_dir=None,
        environment="test",
        code_path=None,
        resolvers=(),
        caller="test",
    )
    return LambdaRuntime().recipe(project)
