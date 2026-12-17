from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from loom.composition import AppConfig, Application, Project
from loom.core.config import ConfigContext
from loom.core.errors import PostCommitError, StoresNotCommittedError
from loom.core.identity import Identity, IdentityContext
from loom.core.job.job import Job
from loom.core.observability.observability import Observability
from loom.core.resources import Resource, ResourceKind
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.coordinator import InvocationOutcome, Uncertain
from loom.core.tracing import get_trace_id
from loom.serverless.aws.lambda_ import LambdaHandler, LambdaRuntime
from loom.serverless.aws.lambda_.functions import EventTrigger
from loom.serverless.aws.lambda_.handler import _EventReader
from loom.testing import LambdaEvent, make
from loom.testing.serverless import QueueableEvent
from tests.helpers.aws import ACCOUNT
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.composition import composition_project
from tests.helpers.loops import event_loops
from tests.helpers.package_writer import ScanPackage
from tests.helpers.sqs import FakeSqs, queue_url
from tests.unit.serverless.aws.lambda_._probe import Probe
from tests.unit.serverless.aws.lambda_._records import (
    WORKER,
    RecordFactory,
    consumed_queues,
    make_record,
    with_worker,
)
from tests.unit.serverless.aws.lambda_._trigger_doubles import (
    _RAN,
    EVENT_FUNCTION,
    EVENTS_ARN,
    EventObserver,
    ImportInvoice,
    ImportObject,
    Serve,
)

__all__ = ["event_loops"]


@pytest.fixture
def sqs() -> FakeSqs:
    """The SQS client every function of the test consumes and settles through."""
    return FakeSqs()


@pytest.fixture
def island(sqs: FakeSqs, monkeypatch: pytest.MonkeyPatch) -> FakeAwsIsland:
    """A consumer of a queue builds its SQS client at Init; here it is the fake, never AWS."""
    return FakeAwsIsland(client=sqs).install(monkeypatch)


@pytest.fixture
def probe() -> tuple[type[Job[None]], Probe]:
    state = Probe()

    class ProbeJob(Job[None]):
        def execute(self, marker: str) -> None:
            state.seen.append((marker, IdentityContext.current().effective.subject, get_trace_id()))
            state.loops.append(asyncio.get_running_loop())
            if marker == "interrupt":
                raise KeyboardInterrupt
            if marker == "cancel":
                raise asyncio.CancelledError
            if marker == "fail":
                raise ValueError("job failed")
            if marker == "committed":
                raise PostCommitError(committed=True, failures=(ValueError("post commit"),))
            if marker == "scope":
                raise StoresNotCommittedError("partially committed")
            if marker == "uncertain":
                outcome = make(
                    InvocationOutcome,
                    stores=(make(Uncertain, key=DEFAULT_STORE, cause=OSError("ack lost")),),
                )
                raise outcome.exception_to_raise(None) or AssertionError(outcome)

    return ProbeJob, state


@pytest.fixture
def seen(probe: tuple[type[Job[None]], Probe]) -> list[tuple[str, str | None, str | None]]:
    return probe[1].seen


@pytest.fixture
def loops(probe: tuple[type[Job[None]], Probe]) -> list[asyncio.AbstractEventLoop]:
    return probe[1].loops


@pytest.fixture
def fifo() -> bool:
    """Whether the consumed queue is FIFO; a test parametrizes ``fifo`` to say so."""
    return False


@pytest.fixture
def project(
    tmp_path: Path,
    island: FakeAwsIsland,
    fifo: bool,
    probe: tuple[type[Job[None]], Probe],
    scanned_package: ScanPackage,
) -> Project:
    """The jobs function ``worker`` over the probe job, consuming FIFO when ``fifo`` is true."""
    document = with_worker({"app": {"name": "lambda-sqs"}}, batch_size=5)
    if fifo:
        document["sqs"]["queues"]["jobs"]["url"] = f"{queue_url('jobs')}.fifo"
    return composition_project(
        ConfigContext.from_dict(document),
        app=make(AppConfig, name="lambda-sqs", entry=WORKER, packages=[scanned_package(probe[0])]),
        code_path=tmp_path,
        config_root=tmp_path,
    )


@pytest.fixture
def built(
    project: Project, probe: tuple[type[Job[None]], Probe]
) -> tuple[LambdaRuntime, Application, list[str]]:
    adapter = LambdaRuntime(jobs=[probe[0]])
    lifecycle: list[str] = []

    @asynccontextmanager
    async def opened() -> AsyncIterator[None]:
        lifecycle.append("open")
        yield
        lifecycle.append("close")

    application = project.compose(adapter)
    application.resources = (
        *application.resources,
        make(Resource, kind=ResourceKind.STORE, name="probe", manager=opened),
    )
    return adapter, application, lifecycle


@pytest.fixture
def handler(built: tuple[LambdaRuntime, Application, list[str]]) -> Iterator[LambdaHandler]:
    adapter, application, _ = built
    yield adapter.mount(application)
    adapter.close()


@pytest.fixture
def record(probe: tuple[type[Job[None]], Probe]) -> RecordFactory:
    return partial(make_record, job_name=probe[0].__qualname__)


@pytest.fixture
def event_attributes() -> Callable[[EventTrigger, dict[str, Any]], dict[str, str]]:
    """Read the identity attributes of a single event envelope."""

    def read(trigger: EventTrigger, event: dict[str, Any]) -> dict[str, str]:
        read = _EventReader("importer", trigger)
        ((envelope, _),) = read(event)
        assert envelope.identity is not None
        assert envelope.identity["subject"] == "svc:importer"
        return dict(envelope.identity.get("attributes") or {})

    return read


@pytest.fixture
def ran() -> Iterator[list[tuple[Any, Identity]]]:
    _RAN.clear()
    yield _RAN
    _RAN.clear()


_EVENT_SOURCES = frozenset({"eventbridge", "s3", "sns", "schedule"})
_SYSTEM = {"subject": "svc:importer"}


@pytest.fixture
def trigger_sqs() -> FakeSqs:
    policy = {
        "deadLetterTargetArn": f"arn:aws:sqs:eu-west-1:{ACCOUNT}:events-dlq",
        "maxReceiveCount": 4,
    }
    return FakeSqs({queue_url("events"): policy})


@pytest.fixture
def serve(
    tmp_path: Path,
    trigger_sqs: FakeSqs,
    monkeypatch: pytest.MonkeyPatch,
    scanned_package: ScanPackage,
) -> Iterator[Serve]:
    """Compose the function *name* of the given *trigger* and bind its handler."""
    FakeAwsIsland(client=trigger_sqs).install(monkeypatch)
    adapters: list[LambdaRuntime] = []

    def compose(
        trigger: dict[str, Any],
        *,
        name: str = EVENT_FUNCTION,
        observer: EventObserver | None = None,
        written: dict[str, Any] | None = None,
        abandoned: str = "discard",
        **options: Any,
    ) -> Any:
        if trigger.get("source") in _EVENT_SOURCES:
            trigger = {"identity": _SYSTEM, **trigger}
        function = {"trigger": trigger} if written is None else written
        document = consumed_queues("events") | {"lambda": {"functions": {name: function}}}
        document["sqs"]["queues"]["events"]["abandoned"] = abandoned
        project = composition_project(
            ConfigContext.from_dict(document),
            app=make(
                AppConfig,
                name="events",
                job_service="inline",
                entry=name,
                packages=[scanned_package(ImportInvoice, ImportObject)],
            ),
            code_path=tmp_path,
            config_root=tmp_path,
        )
        adapter = LambdaRuntime(jobs=[ImportInvoice, ImportObject], **options)
        application = project.compose(adapter)
        if observer is not None:
            application.observability = Observability([observer])
        adapters.append(adapter)
        return adapter.mount(application)

    yield compose
    for adapter in adapters:
        adapter.close()


@pytest.fixture
def queued() -> Callable[[QueueableEvent, str], LambdaEvent]:
    """Delivers an event as the one SQS record of the ``events`` queue its function consumes."""

    def deliver(event: QueueableEvent, message_id: str) -> LambdaEvent:
        return event.via_sqs(message_id=message_id, queue_arn=EVENTS_ARN)

    return deliver


@pytest.fixture
def written_lambda_auth(auth_canary: str) -> ConfigContext:
    return ConfigContext.from_dict(
        {
            "lambda": {
                "functions": {
                    "admin": {
                        "trigger": {
                            "source": "http",
                            "interfaces": ["AdminInterface"],
                            "auth": {"jwt": {"secret": auth_canary}},
                        }
                    },
                    "public": {"trigger": {"source": "http", "interfaces": ["OrdersInterface"]}},
                }
            }
        }
    )
