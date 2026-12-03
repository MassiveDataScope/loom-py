"""One contract application served by FastAPI and by Lambda, behind the same client interface."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.composition import create_app
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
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

__all__ = ["application_openings"]


@pytest.fixture(scope="module")
def contract_project(tmp_path_factory: pytest.TempPathFactory) -> Callable[..., str]:
    """Write the contract project under a fresh module name; return its config path."""

    def write(**options: Any) -> str:
        return write_contract_project(tmp_path_factory.mktemp("contract"), **options)

    return write


@pytest.fixture(scope="module")
def contract_config(contract_project: Callable[..., str]) -> str:
    """One configuration and one codebase, served by both adapters."""
    return contract_project()


def _served_as(entry: str, config: str) -> object:
    """Compose *config* as a deployment does: only ``LOOM__APP__ENTRY`` picks the adapter."""
    with pytest.MonkeyPatch.context() as env:
        env.setenv("LOOM__APP__ENTRY", entry)
        return create_app(config, environment="test")


@pytest.fixture(scope="module")
def fastapi_served(contract_config: str) -> Iterator[Client]:
    app = _served_as("fastapi", contract_config)
    assert isinstance(app, FastAPI)
    with TestClient(app) as test_client:
        yield driven_by(test_client)


@pytest.fixture(scope="module")
def lambda_served(contract_config: str) -> Iterator[Client]:
    handler = _served_as("lambda", contract_config)
    assert isinstance(handler, LambdaHTTPHandler)
    yield lambda_client(handler)
    handler.close()


@pytest.fixture(params=["fastapi_served", "lambda_served"], ids=["fastapi", "lambda"])
def served(request: pytest.FixtureRequest) -> Client:
    """The contract application, served by each adapter in turn."""
    return request.getfixturevalue(request.param)


@pytest.fixture
def open_lambda(contract_project: Callable[..., str]) -> Iterator[Callable[..., LambdaProject]]:
    """Open contract projects on Lambda handlers of their own, closed after the test."""
    opened: list[LambdaHTTPHandler] = []

    def open_project(**options: Any) -> LambdaProject:
        config = contract_project(**options)
        handler = create_app(config, runtime=LambdaRuntime(), environment="test")
        opened.append(handler)
        return LambdaProject(config, handler)

    yield open_project
    for handler in opened:
        handler.close()


@pytest.fixture
def lambda_project(open_lambda: Callable[..., LambdaProject]) -> LambdaProject:
    """The contract project on a Lambda handler of its own, closed after the test."""
    return open_lambda()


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
    """Write a DynamoDB app with two functions serving interfaces over one model."""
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
            "functions": {
                name: {"trigger": {"source": "http", "interfaces": [interface]}}
                for name, interface in (("records", "Records"), ("others", "Others"))
            }
        },
    }
    path = tmp_path / "app.yaml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return str(path)
