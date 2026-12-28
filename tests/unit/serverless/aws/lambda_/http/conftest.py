"""One contract application served by FastAPI and by Lambda, behind the same client interface."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import ExitStack
from pathlib import Path
from typing import cast

import pytest
import uvicorn
import yaml
from typer.testing import CliRunner

from loom.composition import Project, Recipe
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.testing import HttpTestHarness, LambdaTestClient, make
from tests.helpers.auth_installer import AuthInstaller
from tests.helpers.authenticators import HeaderAuthenticator
from tests.helpers.aws import REGION, build_moto_client
from tests.helpers.dynamodb import MotoTable
from tests.helpers.lambda_services import lambda_service
from tests.helpers.package_writer import ScanPackage
from tests.unit.serverless.aws.lambda_.http._clients import (
    AuthorizedHandler,
    Client,
    LambdaProject,
    driven_by,
)
from tests.unit.serverless.aws.lambda_.http.doubles import (
    GATEWAY_AUTH,
    REST_DEFAULTS,
    ContractProject,
    DefaultsCase,
    LifespanStartup,
    MiddlewareA,
    MiddlewareB,
    MiddlewareCheck,
    MiddlewareConfig,
    NamedProject,
    OpenHTTP,
    OpenLambda,
    OpenNamedProject,
    RecordingMiddleware,
    Serve,
    ServeBehindAuthorizer,
)


@pytest.fixture(scope="module")
def contract_project(tmp_path_factory: pytest.TempPathFactory) -> ContractProject:
    return ContractProject(tmp_path_factory)


@pytest.fixture(scope="module")
def contract_config(contract_project: ContractProject) -> str:
    """One configuration and one codebase, served by both adapters."""
    return contract_project()


@pytest.fixture(scope="module")
def open_http() -> Iterator[OpenHTTP]:
    with ExitStack() as stack:
        yield OpenHTTP(stack)


@pytest.fixture(scope="module")
def fastapi_served(contract_config: str, open_http: OpenHTTP) -> Client:
    return open_http("fastapi", contract_config)


@pytest.fixture(scope="module")
def lambda_served(contract_config: str, open_http: OpenHTTP) -> Client:
    return open_http("lambda", contract_config)


@pytest.fixture(params=["fastapi_served", "lambda_served"], ids=["fastapi", "lambda"])
def served(request: pytest.FixtureRequest) -> Client:
    """The contract application, served by each adapter in turn."""
    return cast(Client, request.getfixturevalue(request.param))


@pytest.fixture
def open_lambda(contract_project: ContractProject) -> Iterator[OpenLambda]:
    with ExitStack() as stack:
        yield OpenLambda(contract_project, stack)


@pytest.fixture
def lambda_project(open_lambda: OpenLambda) -> LambdaProject:
    """The contract project on a Lambda handler of its own, closed after the test."""
    return open_lambda()


@pytest.fixture
def project(contract_project: ContractProject) -> OpenNamedProject:
    return OpenNamedProject(contract_project)


@pytest.fixture
def serve() -> Iterator[Serve]:
    with ExitStack() as stack:
        yield Serve(stack)


@pytest.fixture
def gateway_config(project: OpenNamedProject) -> str:
    """The contract project with ``api_gateway`` as the application's mechanism."""
    service = {**NamedProject.http("OpsInterface"), "stores": ["default"]}
    named = project("orders", {"orders": service})
    named.config["app"]["rest"]["auth"] = GATEWAY_AUTH
    return named.silence_cursor_check().save()


@pytest.fixture
def behind_authorizer(serve: Serve, gateway_config: str) -> ServeBehindAuthorizer:
    def behind(authorizer: Mapping[str, object] | None) -> Client:
        handler = cast(LambdaHTTPHandler, serve(gateway_config, environment="production"))
        return driven_by(LambdaTestClient(AuthorizedHandler(handler, authorizer)))

    return behind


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
    """Write a DynamoDB app with two services; the sibling's interface lists the model."""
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
        "services": {
            name: lambda_service({"source": "http", "interfaces": [interface]})
            for name, interface in (("records", "Records"), ("others", "Others"))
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
def fastapi_defaults(defaults_path: str, open_http: OpenHTTP) -> Client:
    return open_http("fastapi", defaults_path)


@pytest.fixture(scope="module")
def lambda_defaults(defaults_path: str, open_http: OpenHTTP) -> Client:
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
    RecordingMiddleware.events = []
    RecordingMiddleware.constructed.clear()
    RecordingMiddleware.installed.clear()
    RecordingMiddleware.settings_seen.clear()
    return RecordingMiddleware


@pytest.fixture
def middleware_authenticator() -> HeaderAuthenticator:
    return HeaderAuthenticator()


@pytest.fixture
def middleware_config(
    contract_project: ContractProject,
    scanned_package: ScanPackage,
    auth_installer: AuthInstaller,
    middleware_authenticator: HeaderAuthenticator,
) -> MiddlewareConfig:
    return MiddlewareConfig(
        contract_project, scanned_package, auth_installer, middleware_authenticator
    )


@pytest.fixture(params=["fastapi", "lambda"], ids=["fastapi", "lambda"])
def middleware_transport(request: pytest.FixtureRequest) -> str:
    return cast(str, request.param)


@pytest.fixture
def middleware_served(
    middleware_transport: str,
    contract_project: ContractProject,
    open_http: OpenHTTP,
    middleware_config: MiddlewareConfig,
    middleware_recording: type[RecordingMiddleware],
) -> Client:
    config = middleware_config(("a", "b"))
    client = open_http(middleware_transport, config)
    middleware_recording.events = contract_project.steps(config)
    return client


@pytest.fixture
def middleware_check() -> MiddlewareCheck:
    return MiddlewareCheck(CliRunner(env={"COLUMNS": "400"}))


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


@pytest.fixture
def lifespan_startup(monkeypatch: pytest.MonkeyPatch) -> LifespanStartup:
    startup = LifespanStartup()
    monkeypatch.setattr(uvicorn, "run", startup)
    return startup
