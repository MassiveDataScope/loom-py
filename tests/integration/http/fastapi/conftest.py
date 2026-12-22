"""Fixtures of the FastAPI agent and A2A surface tests: the conversation doubles."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import ExitStack, closing
from functools import cache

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
from loom.http.fastapi._auth.wiring import ResolvedAuth
from loom.http.fastapi._sql.endpoints import SqlEndpoint
from loom.http.fastapi.runtime import FastAPIRuntime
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
from tests.helpers.package_writer import ScanPackage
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


@pytest.fixture(scope="module")
def challenge_clients(
    tmp_path_factory: pytest.TempPathFactory,
    installed: InstalledEntryPoints,
    module_scanned_package: ScanPackage,
) -> Iterator[Callable[[str, ChallengeCase], TestClient | LambdaTestClient]]:
    """Reuse the mounted client for each transport and parametrized mechanism."""
    with ExitStack() as stack:
        installer = AuthInstaller(module_scanned_package)

        @cache
        def client(transport: str, case: ChallengeCase) -> TestClient | LambdaTestClient:
            directory = tmp_path_factory.mktemp("challenge")
            authenticates = case.authenticator is not None
            packages = (installer.package(case.authenticator),) if authenticates else ()
            path = write_project(
                directory,
                rest={"auth": {"custom": authenticates}, "health_public": not authenticates},
                packages=packages,
            )
            [source] = directory.glob("*/__init__.py")
            with source.open("a", encoding="utf-8") as file:
                file.write(_CHALLENGE_ROUTES)
            if transport == "lambda":
                handler = compose_app(path, runtime=LambdaRuntime(), installed=installed)
                stack.enter_context(closing(handler))
                return stack.enter_context(LambdaTestClient(handler))

            app = compose_app(path, runtime=FastAPIRuntime(), installed=installed)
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
                auth=make(ResolvedAuth, authenticator=case.authenticator, jwt_config=None),
            ).mount_on(app)
            app.add_api_route("/raw/{surface}/{status}", _raw_challenge, methods=["GET"])
            return stack.enter_context(TestClient(app))

        yield client


@pytest.fixture
def challenge_client(
    transport: str,
    challenge_case: ChallengeCase,
    challenge_clients: Callable[[str, ChallengeCase], TestClient | LambdaTestClient],
) -> TestClient | LambdaTestClient:
    return challenge_clients(transport, challenge_case)


async def _raw_challenge(surface: str, status: int, header: str = "") -> None:
    exception = HTTPException if surface == "fastapi" else StarletteHTTPException
    raise exception(status, headers={header: "Basic"} if header else None)
