"""Fixtures of the FastAPI agent and A2A surface tests: the conversation doubles."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import closing
from functools import partial
from pathlib import Path

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from starlette.exceptions import HTTPException as StarletteHTTPException

from loom.composition import create_app as compose_app
from loom.core.di import LoomContainer
from loom.core.errors import Unauthenticated
from loom.core.observability.observability import Observability
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.sql.config import SqlEndpointConfig
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.http.fastapi.sql.endpoints import SqlEndpoint
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.testing import LambdaTestClient, make
from tests.helpers.agents import (
    ConversationRecorder,
    LoadHistory,
    RecordingDepsFactory,
    RecordTurn,
)
from tests.helpers.auth_installer import AuthInstaller
from tests.helpers.challenge_cases import ChallengeCase
from tests.helpers.composition import write_project
from tests.helpers.sql import FakeSqlExecutor, make_connection_config, make_sql_config


@pytest.fixture
def conversation_recorder(container: LoomContainer) -> ConversationRecorder:
    """Recorder the hook and loader use cases resolve from the container."""
    recorder = ConversationRecorder()
    container.register_instance(ConversationRecorder, recorder)
    return recorder


@pytest.fixture
def conversation_deps(container: LoomContainer) -> RecordingDepsFactory:
    """Deps factory serving the hook and the loader through a real executor."""
    return RecordingDepsFactory((RecordTurn, LoadHistory)).registered_in(container)


_CHALLENGE_ROUTES = """

from loom.core.errors import InsufficientAuthentication, Unauthenticated
from loom.http.auth.errors import InvalidCredentials
from loom.testing import make


class ChallengeFailure(UseCase[ConfigRecord, str]):
    async def execute(self, kind: str) -> str:
        errors = {
            "use-case": Unauthenticated(),
            "credentials": InvalidCredentials(),
            "step-up": InsufficientAuthentication("Step up.", max_age=300, acr_values=("urn:mfa",)),
        }
        raise errors[kind]


class ChallengeRoutes(RestInterface[str]):
    prefix = "/challenge"
    routes = (make(RestRoute, use_case=ChallengeFailure, method="GET", path="/{kind}"),)
"""


@pytest.fixture
def mechanism() -> str:
    """The default for tests that exercise only the header authenticator."""
    return "header"


@pytest.fixture
def transport() -> str:
    """The default transport for raw HTTP errors and step-up responses."""
    return "fastapi"


@pytest.fixture
def challenge_case(mechanism: str) -> ChallengeCase:
    """Build the mechanism and credentials requested by this case."""
    if mechanism == "none":
        return make(ChallengeCase, authenticator=None, valid={}, refused={})
    return {
        "jwt": ChallengeCase.jwt,
        "header": ChallengeCase.header,
        "explicit-refusal": partial(ChallengeCase.header, 'ApiKey error="invalid_key"'),
    }[mechanism]()


@pytest.fixture
def challenge_project(
    tmp_path: Path, challenge_case: ChallengeCase, auth_installer: AuthInstaller
) -> str:
    """Write one project with the challenge routes and REST settings."""
    authenticator = challenge_case.authenticator
    authenticates = authenticator is not None
    write = partial(
        write_project,
        tmp_path,
        rest={"auth": {"custom": authenticates}, "health_public": not authenticates},
    )
    path = auth_installer.in_config(write, authenticator)
    [source] = tmp_path.glob("*/__init__.py")
    with source.open("a", encoding="utf-8") as file:
        file.write(_CHALLENGE_ROUTES)
    return path


@pytest.fixture
def challenge_client(
    transport: str,
    challenge_case: ChallengeCase,
    challenge_project: str,
    installed: InstalledEntryPoints,
) -> Iterator[TestClient | LambdaTestClient]:
    """Compose the requested mechanism on the requested transport."""
    compose = partial(compose_app, challenge_project, installed=installed, environment="test")
    if transport == "lambda":
        with (
            closing(compose(runtime=LambdaRuntime())) as handler,
            LambdaTestClient(handler) as client,
        ):
            yield client
        return

    app = compose(runtime=FastAPIRuntime())
    connection = make_connection_config(
        sql_endpoint=make(SqlEndpointConfig, enabled=True, auth="external"),
        allowed_roles=(),
    )
    executor = FakeSqlExecutor(error=Unauthenticated())
    make(
        SqlEndpoint,
        name="analytics",
        connection=connection,
        service=executor.query_service(make_sql_config(analytics=connection)),
        observability=Observability.noop(),
        bound_mechanism=None,
        auth=make(ResolvedAuth, authenticator=challenge_case.authenticator, jwt_config=None),
    ).mount_on(app)
    app.add_api_route("/raw/{surface}/{status}", _raw_challenge, methods=["GET"])
    with TestClient(app) as client:
        yield client


async def _raw_challenge(surface: str, status: int, header: str = "") -> None:
    exception = HTTPException if surface == "fastapi" else StarletteHTTPException
    raise exception(status, headers={header: "Basic"} if header else None)
