"""Fixtures shared by the Prefect unit tests."""

from __future__ import annotations

import json
import sys
import textwrap
import urllib.request
from collections.abc import Callable, Iterator
from importlib.metadata import EntryPoints, entry_points
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import polars as pl
import pytest
from deltalake import write_deltalake
from prefect import Flow
from prefect.context import FlowRunContext
from prefect.runtime import flow_run as prefect_flow_run
from prefect.settings import PREFECT_LOGGING_TO_API_ENABLED, temporary_settings

from loom.core.plugins import entrypoints as entrypoints_module
from loom.etl import CheckpointStore, ETLRunner
from loom.etl.engines.polars._checkpoint import PolarsCheckpointIO
from loom.etl.testing import InMemorySourceReader, InMemoryTargetWriter
from loom.prefect import backfill_flow, deploy_flow, etl_flow
from loom.prefect.flow import _backfill_body, _body, _maintenance, _params
from loom.prefect.manifest import RunManifest
from loom.prefect.notify import NotifyEvent
from loom.testing import make
from tests.helpers.aws import OTHER_REGION, moto_client
from tests.unit.prefect.doubles import (
    PREFECT_SLOT,
    RUN_ID,
    SNS_TOPIC_ARN,
    AcmeFlowSourceRecorder,
    AcmePrefectClient,
    AcmeSampleParams,
    AcmeWindowPipeline,
    AcmeWindowStagingProcess,
    MagicMock,
)


@pytest.fixture
def write_yaml(tmp_path: Path) -> Callable[[str, str], Path]:
    """Write a YAML document under ``tmp_path`` and return its path."""

    def write(name: str, body: str) -> Path:
        path = tmp_path / name
        path.write_text(textwrap.dedent(body), encoding="utf-8")
        return path

    return write


@pytest.fixture
def prefect_run_context() -> Iterator[None]:
    """Open a flow-run context whose run logger does not ship logs to the API."""
    with (
        temporary_settings({PREFECT_LOGGING_TO_API_ENABLED: False}),
        FlowRunContext.model_construct(flow=None, flow_run=None),
    ):
        yield


@pytest.fixture
def deployment_storage(write_yaml, tmp_path, monkeypatch):
    """Seed a local Delta table and keep deployment test runs off external services."""
    monkeypatch.setenv("LOOM_ENV", "local")
    monkeypatch.delenv("LOOM_STORAGE_CONFIG_PATH", raising=False)
    monkeypatch.delenv("PROMETHEUS_PUSHGATEWAY_URL", raising=False)
    raw = tmp_path / "raw"
    write_deltalake(str(raw), pl.DataFrame({"id": [1]}))
    return write_yaml(
        "storage.yaml",
        f"""
        storage:
          engine: polars
          missing_table_policy: create
          tables:
            raw.events:
              path: {{uri: {raw}}}
            staging.events:
              path: {{uri: {tmp_path / "staging"}}}
        observability:
          log:
            enabled: false
          lineage:
            enabled: true
            root: {tmp_path / "lineage"}
        """,
    )


@pytest.fixture
def environment_reads(monkeypatch: pytest.MonkeyPatch) -> list[EntryPoints]:
    """What each call loom makes to the stdlib ``entry_points`` returned, in order.

    It spies on the stdlib boundary of ``loom.core.plugins.entrypoints``, not on loom's own code.
    """
    reads: list[EntryPoints] = []

    def recorded() -> EntryPoints:
        reads.append(entry_points())
        return reads[-1]

    monkeypatch.setattr(entrypoints_module, "entry_points", recorded)
    return reads


@pytest.fixture
def recording_manifest():
    """Record the keys passed through the manifest-store port."""
    return _RecordingManifestStore()


@pytest.fixture
def empty_manifest() -> RunManifest:
    """A run that has not finished any step yet."""
    return make(RunManifest, steps=())


@pytest.fixture
def recording_notifier():
    """Record the events emitted by the Prefect hook."""
    return _RecordingNotifier()


@pytest.fixture
def notification_run():
    """Return the attributes Prefect passes to a terminal-state hook."""
    return SimpleNamespace(name="run-1", parameters={}, total_run_time=None, id=None)


@pytest.fixture
def deployment_modules(monkeypatch):
    """Expose the flow as a worker would import it."""
    module = ModuleType("flows.orders_ledger")
    module.__file__ = _SOURCE_FILE
    monkeypatch.setitem(sys.modules, module.__name__, module)
    return module


@pytest.fixture
def deploy_recorded(monkeypatch, deployment_modules):
    """Run deployment registration with Prefect's source boundary recorded."""
    recorder = AcmeFlowSourceRecorder()
    monkeypatch.setattr(Flow, "from_source", recorder)

    def deploy(flow):
        deploy_flow(flow, env="local")
        return {**recorder.deploy.call_args.kwargs, **recorder.calls[-1]}

    return deploy


@pytest.fixture
def slack_requests(monkeypatch):
    """Capture the real notifier's request at the urllib boundary."""
    requests = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def read(self):
            return b""

    def post(request, *, timeout):
        requests.append(json.loads(request.data))
        return Response()

    monkeypatch.setattr(urllib.request, "urlopen", post)
    return requests


@pytest.fixture
def notification_event():
    """Return an event factory for exercising notification state and rendering."""

    def event(**fields):
        return make(
            NotifyEvent,
            **{
                "flow_name": "etl-x",
                "flow_run_name": "run-1",
                "flow_run_url": "https://prefect/runs/1",
                "state": "Failed",
                "correlation_id": "corr-1",
                "message": "boom",
                **fields,
            },
        )

    return event


_SOURCE_FILE = "/app/src/flows/orders_ledger.py"
_YAML = textwrap.dedent(
    """\
    correlation_field: updated_at_from
    tags: [ads]
    params: {}
    environments:
      local:
        work_pool: loom-fargate
    """
)
_STAGING = AcmeWindowStagingProcess.__name__


class _RecordingManifestStore:
    """Records the correlation id of every manifest a run loads or deletes, and every one saved."""

    def __init__(self) -> None:
        self.loaded: list[str] = []
        self.deleted: list[str] = []
        self.saved: list[RunManifest] = []
        self.stored: RunManifest | None = None
        self.before_save: Callable[[], None] = lambda: None

    def load(self, correlation_id: str) -> RunManifest | None:
        self.loaded.append(correlation_id)
        return self.stored

    def save(self, manifest: RunManifest) -> None:
        self.before_save()
        self.saved.append(manifest)

    def delete(self, correlation_id: str) -> None:
        self.deleted.append(correlation_id)


class _RecordingNotifier:
    """Records every event a flow hook sends."""

    def __init__(self) -> None:
        self.events: list[NotifyEvent] = []

    def notify(self, event: NotifyEvent) -> None:
        self.events.append(event)


@pytest.fixture
def deployment_flows(write_yaml, deployment_storage):
    """Build ETL deployments with local storage and an optional trigger or notification."""

    def build(deployment=None, manifest_store=None, extra_yaml=""):
        return etl_flow(
            name="orders-ledger",
            deployment=deployment,
            pipeline=AcmeWindowPipeline,
            params_type=AcmeSampleParams,
            config_path=str(write_yaml("orders.yaml", _YAML + extra_yaml)),
            storage_config_path=str(deployment_storage),
            source_file=_SOURCE_FILE,
            manifest_store=manifest_store,
        )

    return build


@pytest.fixture
def deployment_backfills(write_yaml, deployment_storage, recording_manifest):
    """Build a backfill whose slice manifest keys can be inspected."""

    def build(deployment=None):
        return backfill_flow(
            name="orders-ledger",
            deployment=deployment,
            pipeline=AcmeWindowPipeline,
            params_type=AcmeSampleParams,
            config_path=str(write_yaml("backfill.yaml", _YAML)),
            storage_config_path=str(deployment_storage),
            manifest_store=recording_manifest,
            source_file=_SOURCE_FILE,
            per_chunk_processes=[_STAGING],
            finalize_processes=[_STAGING],
            window_start_field="updated_at_from",
            window_end_field="updated_at_to",
        )

    return build


@pytest.fixture
def published(tmp_path: Path, from_yaml: MagicMock) -> InMemoryTargetWriter:
    """The tables a flow run writes through a real runner, with its temps under ``tmp_path``."""
    writer = InMemoryTargetWriter()
    from_yaml.return_value = ETLRunner(
        InMemorySourceReader({"src": pl.LazyFrame({"id": [1]})}),
        writer,
        checkpoint_store=CheckpointStore(str(tmp_path / "temps"), backend=PolarsCheckpointIO({})),
    )
    return writer


class _SnsTopic:
    """SNS topic with a queue subscribed to capture published messages."""

    def __init__(self) -> None:
        sns = moto_client("sns", OTHER_REGION)
        self._sqs = moto_client("sqs", OTHER_REGION)
        sns.create_topic(Name="etl-failures")
        self._queue = self._sqs.create_queue(QueueName="published")["QueueUrl"]
        arn = self._sqs.get_queue_attributes(QueueUrl=self._queue, AttributeNames=["QueueArn"])
        sns.subscribe(
            TopicArn=SNS_TOPIC_ARN, Protocol="sqs", Endpoint=arn["Attributes"]["QueueArn"]
        )

    def published(self) -> list[dict[str, str]]:
        received = self._sqs.receive_message(QueueUrl=self._queue, MaxNumberOfMessages=10)
        return [json.loads(message["Body"]) for message in received.get("Messages", [])]


@pytest.fixture
def sns_topic(mocked_aws: None) -> _SnsTopic:
    """Capture SNS messages through a subscribing queue."""
    return _SnsTopic()


@pytest.fixture
def maintenance_config(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    loader = MagicMock()
    loader.return_value.parse_sections.return_value = MagicMock(), MagicMock()
    monkeypatch.setattr(_maintenance.ETLConfig, "from_yaml", loader)
    return loader


@pytest.fixture
def from_yaml(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    recorder = MagicMock()
    for module in (_body, _backfill_body):
        monkeypatch.setattr(module.ETLRunner, "from_yaml", recorder)
        monkeypatch.setattr(module, "build_observers", lambda *a, **k: [])
        monkeypatch.setattr(module, "prefect_flow_run_id", lambda: None)
    return recorder


@pytest.fixture
def events() -> list[str]:
    return []


@pytest.fixture
def in_run(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(prefect_flow_run.FIELDS, "id", lambda: str(RUN_ID))
    monkeypatch.setitem(prefect_flow_run.FIELDS, "scheduled_start_time", lambda: PREFECT_SLOT)


@pytest.fixture
def stored(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The parameters the Prefect API holds for the current run."""
    parameters: dict[str, Any] = {}
    ctx = SimpleNamespace(flow_run=SimpleNamespace(id=RUN_ID, parameters=parameters))
    monkeypatch.setattr(_params, "FlowRunContext", SimpleNamespace(get=lambda: ctx))
    return parameters


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch, events: list[str]) -> AcmePrefectClient:
    fake = AcmePrefectClient(events)
    monkeypatch.setattr(_params, "get_client", fake)
    return fake


@pytest.fixture
def invoked(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Any, Any]]:
    """Captures ``(params, run_key)`` of every runner invocation of ``etl_flow``."""
    calls: list[tuple[Any, Any]] = []
    monkeypatch.setattr(
        _body.EtlFlowBody,
        "_invoke_runner",
        lambda _self, _path, params, _pending, attempt, *_rest, **_kw: calls.append(
            (params, attempt.run_key)
        ),
    )
    monkeypatch.setattr(_body, "build_observers", lambda *a, **k: [])
    return calls


@pytest.fixture
def run_etl(tmp_path: Path, stored: dict[str, Any]) -> Callable[..., None]:
    from tests.unit.prefect.test_run_params import _etl

    flow = _etl(tmp_path)

    def run(run_date: str = "${yesterday}", updated_at_to: str = "${now}", **params: Any) -> None:
        stored.clear()
        stored.update(run_date=run_date, updated_at_to=updated_at_to, **params)
        flow.fn(**stored)

    return run
