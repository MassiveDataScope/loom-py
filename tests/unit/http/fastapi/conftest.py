"""Fixtures shared by the FastAPI adapter unit tests."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import ExitStack, closing
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.composition import Project, create_app
from loom.core.bootstrap import Kernel, create_kernel
from loom.core.use_case.use_case import UseCase
from loom.http.fastapi import health as health_module
from loom.http.fastapi.auth.exclusions import AuthExclusions
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.testing import LambdaTestClient
from tests.helpers.composition import (
    ProjectFactory,
    composition_project,
    store_context,
)
from tests.helpers.package_writer import EntryPointInstaller, ScanPackage
from tests.helpers.sql import DEFAULT_URL, READER_ROLE
from tests.unit.http.fastapi.doubles import (
    HEALTH_PATH,
    BuildKernel,
    GetHealth,
    LabelledRecord,
    ProbedBackend,
    ServeSource,
)


@pytest.fixture
def yaml_discovered_use_case(scanned_package: ScanPackage) -> Project:
    """A YAML route names a discovered use case whose main model is outside the scan."""

    class RecordLabel(UseCase[LabelledRecord, str]):
        read_only = True

        def __init__(self) -> None:
            super().__init__()

        async def execute(self) -> str:
            return "Sample"

    package = scanned_package(RecordLabel)
    return composition_project(
        store_context(
            app={
                "name": "records",
                "packages": [package],
                "job_service": "inline",
                "rest": {
                    "interfaces": {
                        "records": {
                            "prefix": "/records",
                            "routes": [
                                {"method": "GET", "path": "/", "use_case": f"{package}:RecordLabel"}
                            ],
                        }
                    }
                },
            }
        )
    )


@pytest.fixture
def probed_backend(
    installed_entry_points: EntryPointInstaller, monkeypatch: pytest.MonkeyPatch
) -> type[ProbedBackend]:
    installed_entry_points(
        "loom.stores.plugins", probed=f"{ProbedBackend.__module__}:{ProbedBackend.__name__}"
    )
    monkeypatch.setattr(ProbedBackend, "ready", None)
    return ProbedBackend


_CLOCK_APP_SOURCE = '''\
"""Fixture app whose use case injects a port no repository provides."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import ExitStack, closing

from typing import Any

from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from tests.unit.http.fastapi.doubles import Clock


class ClockRecord(BaseModel):
    __tablename__ = "clock_records_fixture"

    id: int = ColumnField(primary_key=True, autoincrement=True)


class NowUseCase(UseCase[ClockRecord, str]):
    def __init__(self, clock: Clock) -> None:
        super().__init__()
        self._clock = clock

    async def execute(self, **kwargs: Any) -> str:
        return self._clock.now()


class NowInterface(RestInterface[str]):
    prefix = "/now"
    routes = (RestRoute(use_case=NowUseCase, method="GET", path="/"),)
'''


@pytest.fixture
def clock_app_config(fixture_project: ProjectFactory) -> str:
    """The config of a project whose use case injects a :class:`Clock` nothing binds."""
    return fixture_project(source=_CLOCK_APP_SOURCE)


_RUNTIME_CLIENTS: dict[str, Callable[[str, ExitStack], TestClient | LambdaTestClient]] = {
    "fastapi": lambda config, stack: stack.enter_context(
        TestClient(create_app(config, runtime=FastAPIRuntime(), environment="test"))
    ),
    "lambda": lambda config, stack: stack.enter_context(
        LambdaTestClient(
            stack.enter_context(
                closing(create_app(config, runtime=LambdaRuntime(), environment="test"))
            )
        )
    ),
}


@pytest.fixture(params=list(_RUNTIME_CLIENTS))
def serve(request: pytest.FixtureRequest, fixture_project: ProjectFactory) -> Iterator[ServeSource]:
    """Serve a project's source through each runtime; close every client and app at the end."""
    client_of = _RUNTIME_CLIENTS[request.param]
    with ExitStack() as stack:

        def open_client(source: str) -> TestClient | LambdaTestClient:
            return client_of(fixture_project(source=source), stack)

        yield open_client


@pytest.fixture
def get_health() -> GetHealth:
    def get(app: FastAPI) -> tuple[int, Any]:
        with TestClient(app) as client:
            response = client.get(HEALTH_PATH)
            return response.status_code, response.json()

    return get


@pytest.fixture
def default_exclusions() -> AuthExclusions:
    """Exclusions whose ``exclude_paths`` keeps its default: each surface opens its own path."""
    return AuthExclusions(None)


@pytest.fixture
def identity_sql_at() -> Callable[[str], dict[str, Any]]:
    """The ``sql`` section of one identity-bound endpoint mounted at the given path."""

    def section(path: str) -> dict[str, Any]:
        endpoint = {"enabled": True, "auth": "identity", "path": path}
        connection = {
            "backend": "clickhouse",
            "url": DEFAULT_URL,
            "allowed_roles": [],
            "default_role": READER_ROLE,
            "sql_endpoint": endpoint,
        }
        return {"connections": {"analytics": connection}}

    return section


@pytest.fixture
def health_clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The health module's monotonic clock, pinned to the one cell this list holds."""
    now = [100.0]
    monkeypatch.setattr(health_module, "monotonic", lambda: now[0])
    return now


@pytest.fixture
def build_kernel() -> BuildKernel:
    def build(*use_cases: type[UseCase[Any, Any]]) -> Kernel:
        return create_kernel(config=object(), use_cases=list(use_cases))

    return build
