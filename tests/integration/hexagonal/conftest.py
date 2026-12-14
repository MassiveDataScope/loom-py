"""Compose acme shipping on each transport, its agent and MCP server answered by stubs.

The stub resolvers implement :class:`~loom.core.execution.ExecutionResolver`.
Every handle they return reads who it acts as on each call the way loom's own
handles do (:func:`~loom.ai.errors.require_authenticated`) and writes it down.
The transport's own adapter composes the application in the testing mode of
its recipe (the mode :class:`~loom.testing.HttpTestHarness` composes in), the
one where resolvers other than the agent runtime's are bound; the production
mode is composed by ``compose_strictly``, and refuses.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Callable, Iterator
from typing import Any

import httpx
import pytest
from celery.signals import worker_init, worker_shutdown
from fastapi.testclient import TestClient
from starlette.types import ASGIApp

from loom.ai.abc import AgentAnswer, AgentUsage
from loom.ai.errors import require_authenticated
from loom.celery.runtime import CeleryRuntime
from loom.composition import Application, Project, Recipe, Runtime
from loom.core.config import ConfigContext
from loom.core.di.container import LoomContainer
from loom.core.identity import NO_DELEGATION, Delegation, Identity, reset_identity, set_identity
from loom.core.job import JobService
from loom.core.job.context import flush_pending_dispatches
from loom.core.job.envelope import JobEnvelope
from loom.core.job.handle import JobHandle
from loom.core.log_names import LogField
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.use_case.kinds import AGENT, MCP
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaHandler, LambdaRuntime
from loom.testing import LambdaEvent, LambdaTestClient, make
from tests.helpers.auth_installer import CUSTOM_AUTH
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.celery import WorkerDouble, isolated_signals
from tests.helpers.composition import Serving, WithOverrides, composition_project
from tests.integration.hexagonal.adapters import ANA, BO, gateway_root
from tests.integration.hexagonal.shipping import TrackShipment, TrackShipmentJob

SHIPPING = "tests.integration.hexagonal.shipping"
API_FUNCTION = "acme-api"
WORKER_FUNCTION = "acme-worker"
STATUS = "in transit"
PATH_TO_GATEWAY = "TrackShipment -> queries: ShipmentQueries: gateway"
CALLERS = pytest.mark.parametrize("caller", [ANA, BO], ids=["ana", "bo"])
RENDEZVOUS_SECONDS = 2
BAD_IDENTITIES: dict[str, object] = {
    "empty-subject": {"subject": ""},
    "not-a-mapping": "ana",
    "subject-not-a-string": {"subject": 1},
    "expired": Delegation(ANA, 0.0).encoded(),
    "unreadable-until": {**(Delegation(ANA, None).encoded() or {}), "until": "x"},
}
"""Identity fields a queued job may carry that name no caller it may act as."""

Module = Callable[[LoomContainer], None]
Call = tuple[str, Identity]


@dataclasses.dataclass(frozen=True, slots=True)
class ShipmentScenario:
    """The expected notice and report for a fixture shipment."""

    shipment_id: str = "ACME-1"

    @property
    def params(self) -> dict[str, str]:
        return {"shipment_id": self.shipment_id}

    @property
    def path(self) -> str:
        return f"/shipments/{self.shipment_id}"

    def notice_for(self, identity: Identity) -> str:
        """The notice the stub agent words for *identity*."""
        return f"{identity.subject}: Tell the customer that {self.shipment_id} is {STATUS}."

    def report_for(self, identity: Identity) -> dict[str, str]:
        """The report ``TrackShipment`` returns to *identity*."""
        return {
            "shipment_id": self.shipment_id,
            "status": STATUS,
            "notice": self.notice_for(identity),
        }

    @staticmethod
    def acted_as(*identities: Identity) -> list[Call]:
        """The calls made in order by one shipment run as each identity."""
        return [
            call for who in identities for call in (("mcp:track_shipment", who), ("agent", who))
        ]

    async def dispatched_by(
        self, application: Application, caller: Identity | None
    ) -> JobHandle[str]:
        """Dispatch the job as *caller* and return its handle once the job has run."""
        token = set_identity(caller)
        try:
            handle = application.jobs.dispatch_after_commit(TrackShipmentJob, params=self.params)
        finally:
            reset_identity(token)
        await flush_pending_dispatches()
        await application.jobs.wait_until_idle()
        return handle

    async def run_as(self, application: Application, caller: Identity) -> str:
        set_identity(caller)
        service = application.kernel.container.resolve(JobService)
        return await service.run(TrackShipmentJob, params=self.params)

    def job_event(self, caller: Identity | None) -> LambdaEvent:
        return LambdaEvent.jobs(TrackShipmentJob, params=self.params, identity=caller)

    def enqueued_with(self, identity: object) -> dict[str, Any]:
        return {"params": self.params, "identity": identity}

    def job_body(self, identity: object) -> str:
        """Encode an SQS envelope with the supplied raw identity field."""
        envelope = json.loads(
            JobEnvelope.for_job(
                TrackShipmentJob, delegation=NO_DELEGATION, params=self.params
            ).encode()
        )
        return json.dumps({**envelope, "identity": identity})

    async def served(
        self, application: Application, app: ASGIApp, headers: dict[str, str]
    ) -> object:
        async with (
            application.running(),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://acme.test"
            ) as client,
        ):
            return (await client.get(self.path, headers=headers)).json()


SHIPMENT = make(ShipmentScenario)
SECOND_SHIPMENT = make(ShipmentScenario, shipment_id="ACME-2")


@dataclasses.dataclass
class Seen:
    """Who each stub handle acted as, call by call, as ``(handle, identity)``.

    With a ``rendezvous``, each MCP call waits there before it reads who it
    acts as, so the executions it gathers are all in flight at that moment.
    """

    calls: list[Call] = dataclasses.field(default_factory=list)
    rendezvous: asyncio.Barrier | None = None

    def record(self, handle: str) -> Identity:
        caller = require_authenticated(handle)
        self.calls.append((handle, caller))
        return caller

    async def meet(self) -> None:
        if self.rendezvous is not None:
            async with asyncio.timeout(RENDEZVOUS_SECONDS):
                await self.rendezvous.wait()


class TrackingHandle:
    """The tracking server: answers ``track_shipment`` with :data:`STATUS`."""

    def __init__(self, seen: Seen) -> None:
        self._seen = seen

    async def call_untyped(self, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
        await self._seen.meet()
        self._seen.record(f"mcp:{tool}")
        return {"shipment_id": arguments["shipment_id"], "status": STATUS}


class WriterHandle:
    """The notice writer: answers every prompt with a notice addressed to the caller."""

    def __init__(self, seen: Seen) -> None:
        self._seen = seen

    async def run(self, prompt: str) -> AgentAnswer[str]:
        caller = self._seen.record("agent")
        usage = make(AgentUsage, input_tokens=0, output_tokens=0, requests=1, duration_ms=0)
        return make(AgentAnswer, output=f"{caller.subject}: {prompt}", usage=usage)


class StubResolver:
    """Resolves every declaration of its kind to one handle, keeping the declarations."""

    def __init__(self, handle: object) -> None:
        self._handle = handle
        self.declarations: list[Any] = []

    def resolve(self, declaration: object, annotation: object) -> object:
        self.declarations.append(declaration)
        return self._handle


@dataclasses.dataclass
class Stubs:
    """The agent and MCP resolvers, and the module binding them."""

    agent: StubResolver
    mcp: StubResolver

    def register(self, container: LoomContainer) -> None:
        container.kinds.register(AGENT, self.agent)
        container.kinds.register(MCP, self.mcp)


class Stubbed:
    """*transport*'s own adapter, composing in testing mode with the stub resolvers bound."""

    def __init__(self, transport: Runtime[Any], stubs: Stubs, root: Module) -> None:
        self._transport = transport
        self._stubs = stubs
        self._root = root

    def recipe(self, project: Project) -> Recipe:
        recipe = self._transport.recipe(project)
        return dataclasses.replace(
            recipe,
            agents=False,
            lenient=True,
            overrides=(*recipe.overrides, self._root, self._stubs.register),
        )

    def mount(self, application: Application) -> Any:
        return self._transport.mount(application)


@pytest.fixture(scope="session")
def shipping_config() -> dict[str, Any]:
    """One route, an HTTP and a jobs Lambda function, an eager worker, no database."""
    route = {"use_case": f"{SHIPPING}:TrackShipment", "method": "GET", "path": "/{shipment_id}"}
    api = {"source": "http", "interfaces": ["shipments"], "auth": CUSTOM_AUTH}
    return {
        "app": {
            "name": "acme-shipping",
            "job_service": "inline",
            "packages": [SHIPPING, gateway_root.__module__],
            "rest": {
                "docs_url": None,
                "redoc_url": None,
                "openapi_url": None,
                "auth": CUSTOM_AUTH,
                "interfaces": {"shipments": {"prefix": "/shipments", "routes": [route]}},
            },
        },
        "stores": {"default": {"backend": "none"}},
        "aws": {"region": "us-east-1"},
        "sqs": {
            "queues": {
                "jobs": {
                    "url": "https://sqs.us-east-1.amazonaws.com/123456789012/loom-jobs",
                    "abandoned": "discard",
                }
            }
        },
        "lambda": {
            "functions": {
                API_FUNCTION: {"trigger": api},
                WORKER_FUNCTION: {"trigger": {"source": "jobs", "queue": {"name": "jobs"}}},
            }
        },
        "celery": {
            "broker_url": "memory://",
            "result_backend": "cache+memory://",
            "task_always_eager": True,
        },
    }


TRANSPORTS: dict[str, Callable[[], Runtime[Any]]] = {
    "fastapi": FastAPIRuntime,
    "lambda-http": lambda: LambdaRuntime(function=API_FUNCTION),
    "lambda-jobs": lambda: LambdaRuntime(function=WORKER_FUNCTION, jobs=(TrackShipmentJob,)),
    "celery": lambda: CeleryRuntime(jobs=(TrackShipmentJob,)),
    "inline-jobs": lambda: Serving(use_cases=(TrackShipment,), jobs=(TrackShipmentJob,)),
}
"""Each entry point's own adapter, as acme builds it; ``inline-jobs`` mounts no transport."""


@pytest.fixture(scope="session")
def project(installed: InstalledEntryPoints, shipping_config: dict[str, Any]) -> Project:
    """Share the shipping configuration and discovery across fresh compositions."""
    return composition_project(ConfigContext.from_dict(shipping_config), installed=installed)


@pytest.fixture
def seen() -> Seen:
    """Who the stub handles acted as."""
    return make(Seen)


@pytest.fixture
def stubs(seen: Seen) -> Stubs:
    """The stub agent and MCP resolvers."""
    return make(
        Stubs, agent=StubResolver(WriterHandle(seen)), mcp=StubResolver(TrackingHandle(seen))
    )


Compose = Callable[..., tuple[Application, Any]]


@pytest.fixture
def compose(project: Project, stubs: Stubs) -> Iterator[Compose]:
    """Compose acme shipping on *transport* with *root*; return the application and its entry.

    A Lambda function's handler is closed when the test ends.
    """
    opened: list[LambdaRuntime] = []

    def build(transport: str, root: Module = gateway_root) -> tuple[Application, Any]:
        adapter = TRANSPORTS[transport]()
        if isinstance(adapter, LambdaRuntime):
            opened.append(adapter)
        stubbed = Stubbed(adapter, stubs, root)
        application = project.compose(stubbed)
        return application, stubbed.mount(application)

    yield build
    for adapter in opened:
        adapter.close()


@pytest.fixture
def compose_strictly(project: Project) -> Callable[..., Application]:
    """Compose acme shipping on *transport* with *root* as production does, with no stub."""

    def build(transport: str, root: Module = gateway_root) -> Application:
        return project.compose(WithOverrides(TRANSPORTS[transport](), root))

    return build


_isolated_signals = isolated_signals(worker_init, worker_shutdown)


@pytest.fixture
def task(compose: Compose) -> Iterator[Any]:
    """Run the shipping worker's eager task."""
    _, celery_app = compose("celery")
    worker_init.send(sender=WorkerDouble())
    yield celery_app.tasks[JobEnvelope.wire_name_for(TrackShipmentJob)]
    worker_shutdown.send(sender=None)


@pytest.fixture
def application(compose: Compose) -> Application:
    """Run shipping jobs on the inline job service without a transport."""
    return compose("inline-jobs")[0]


@pytest.fixture
def lambda_worker(compose: Compose, island: FakeAwsIsland) -> LambdaHandler:
    """Serve the shipping jobs Lambda over a stand-in SQS."""
    return compose("lambda-jobs")[1]


@pytest.fixture
def lambda_failures(
    caplog: pytest.LogCaptureFixture,
) -> Callable[[], list[tuple[str, str]]]:
    def recorded() -> list[tuple[str, str]]:
        return [
            (record.getMessage(), record.exc_info[0].__name__)
            for record in caplog.records
            if LogField.REASON in record.__dict__ and record.exc_info and record.exc_info[0]
        ]

    return recorded


HTTP_CLIENTS = {"fastapi": TestClient, "lambda-http": LambdaTestClient}


@pytest.fixture(params=list(HTTP_CLIENTS))
def http_client(
    request: pytest.FixtureRequest, compose: Compose
) -> Iterator[TestClient | LambdaTestClient]:
    """Serve shipping over FastAPI or Lambda HTTP."""
    _, entry = compose(request.param)
    with HTTP_CLIENTS[request.param](entry) as client:
        yield client
