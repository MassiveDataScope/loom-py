"""Fixtures of the FastAPI agent and A2A surface tests: the conversation doubles."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import ExitStack

import pytest
import yaml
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
from tests.helpers.agent_entry_points import ANSWER_SPEC, FAKE_ENGINE
from tests.helpers.agents import (
    AGENT,
    ConversationRecorder,
    LoadHistory,
    RecordingDepsFactory,
    RecordTurn,
)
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


@pytest.fixture(scope="class")
def challenge_cases() -> dict[str, ChallengeCase]:
    """Build fresh mechanisms and credentials for the requests of this class."""
    return {
        "jwt": ChallengeCase.jwt(),
        "header": ChallengeCase.header(),
        "explicit-refusal": ChallengeCase.header('ApiKey error="invalid_key"'),
        "none": make(ChallengeCase),
    }


@pytest.fixture(scope="class")
def challenge_project(tmp_path_factory: pytest.TempPathFactory) -> Callable[[ChallengeCase], str]:
    """Write one project with the acceptance routes and the agent's spec."""

    def write(case: ChallengeCase) -> str:
        directory = tmp_path_factory.mktemp("challenge")
        spec = directory / "ai" / "agents" / "answer.yaml"
        spec.parent.mkdir(parents=True)
        spec.write_text(yaml.safe_dump({**ANSWER_SPEC, "name": AGENT}), encoding="utf-8")
        ai = {
            "engine": FAKE_ENGINE.name,
            "specs": ["ai/agents/*.yaml"],
            "models": {"default": {"provider": "fake", "model": "fake-model"}},
        }
        rest = {}
        if case.authenticator is not None:
            ai.update(
                endpoints={AGENT: {"enabled": True, "auth": "identity"}},
                a2a={"base_url": "https://agents.example.com", "expose": [AGENT]},
            )
            rest = {"auth": {"custom": True}, "health_public": False}
        path = write_project(directory, rest=rest, sections={"ai": ai})
        [source] = directory.glob("*/__init__.py")
        with source.open("a", encoding="utf-8") as file:
            file.write(_CHALLENGE_ROUTES)
        return path

    return write


@pytest.fixture(scope="class")
def challenge_clients(
    challenge_cases: dict[str, ChallengeCase],
    challenge_project: Callable[[ChallengeCase], str],
    installed: InstalledEntryPoints,
) -> Iterator[dict[tuple[str, str], TestClient | LambdaTestClient]]:
    """One app per mechanism and transport, including the unconfigured fallback."""
    installed = installed.with_entries(FAKE_ENGINE)
    with ExitStack() as stack:
        clients = {}
        for name, case in challenge_cases.items():
            path = challenge_project(case)
            app = compose_app(
                path,
                runtime=FastAPIRuntime(authenticator=case.authenticator),
                installed=installed,
                environment="test",
            )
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
            clients["fastapi", name] = stack.enter_context(TestClient(app))
            handler = compose_app(
                path,
                runtime=LambdaRuntime(authenticator=case.authenticator),
                installed=installed,
                environment="test",
            )
            stack.callback(handler.close)
            clients["lambda", name] = stack.enter_context(LambdaTestClient(handler))
        yield clients


async def _raw_challenge(surface: str, status: int, header: str = "") -> None:
    exception = HTTPException if surface == "fastapi" else StarletteHTTPException
    raise exception(status, headers={header: "Basic"} if header else None)
