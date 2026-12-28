"""Fixtures shared by unit tests across packages."""

from __future__ import annotations

import io
import json
import logging
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, Unpack

import pytest

from loom.core.authz import ElevableScope
from loom.core.checks import UNSCOPED, CheckRun, CheckScope, DeployReport
from loom.core.config import ConfigContext
from loom.core.config.observability import OtelConfig
from loom.core.environment import Environment
from loom.core.environment_variables import LAMBDA_LOG_FORMAT_VARIABLE
from loom.core.logger.identity import LogIdentity
from loom.core.observability.observability import Observability
from loom.core.observability.observer.log import LogLifecycleObserver
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.testing import make
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.deploy_checks import EMPTY_SCAN, DeployReportFactory, DeployRunOverrides
from tests.helpers.loggers import (
    APP,
    JSON_SETTINGS,
    LAMBDA_SETTINGS,
    TEXT_SETTINGS,
    CapturedOtelLogs,
    LambdaLoggerHandler,
    Output,
    configured,
    logfmt_fields,
)
from tests.helpers.rds import FakeRdsSigner

if TYPE_CHECKING:
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    from tests.helpers.elevation import EditorPolicy


class ShopStores(Protocol):
    """Write a configuration of one store whose database users name their services."""

    def __call__(
        self,
        *,
        users: dict[str, Any] | None = None,
        opening: tuple[str, ...] = ("worker", "api"),
        **section: object,
    ) -> dict[str, Any]: ...


@pytest.fixture
def shop_stores() -> ShopStores:
    """A ``shop`` store: ``worker`` and ``api`` open it, each with its own user."""

    def write(
        *,
        users: dict[str, Any] | None = None,
        opening: tuple[str, ...] = ("worker", "api"),
        **section: object,
    ) -> dict[str, Any]:
        declared = users
        if declared is None:
            declared = {
                "shop__worker": {"login": True, "access": "write", "service": "worker"},
                "shop__api": {"login": True, "access": "read", "service": "api"},
                "operator_reader": {"login": True, "access": "read_all"},
            }
        schema = {
            "name": "shop",
            "roles": {"owner": "shop__owner", "migrator": "shop__migrator"},
            "groups": {"readers": "shop__read_access", "writers": "shop__write_access"},
            "database_users": declared,
        }
        store = {
            "backend": "sqlalchemy",
            "url": "postgresql+asyncpg://db.internal:5432/shop",
            "schema": schema,
            **section,
        }
        return {
            "services": {name: {"stores": ["default"]} for name in opening},
            "stores": {"default": store},
        }

    return write


@pytest.fixture
def deploy_report(installed: InstalledEntryPoints) -> DeployReportFactory:
    """Run the installed checks by default, with overrides for the inputs under test."""

    def run(
        config: ConfigContext,
        *,
        scope: CheckScope = UNSCOPED,
        **overrides: Unpack[DeployRunOverrides],
    ) -> DeployReport:
        inputs = {
            "installed": installed,
            "scan": EMPTY_SCAN,
            **overrides,
        }
        return make(CheckRun, config=config, **inputs).run(scope)

    return run


@pytest.fixture
def auth_canary() -> str:
    """Return a literal that must stay inside the written auth configuration."""
    return "manifest-auth-canary-6bdc290e4f1c"


@pytest.fixture
def config_document(request: pytest.FixtureRequest, tmp_path: Path) -> Path:
    config = tmp_path / "input.yaml"
    config.write_bytes(request.param)
    return config


@pytest.fixture(params=("file", "parent"), ids=("unreadable-file", "unsearchable-parent"))
def unreadable_config(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Path]:
    parent = tmp_path / "permissioncanary"
    parent.mkdir()
    config = parent / "input.yaml"
    config.touch()
    locked = {"file": config, "parent": parent}[request.param]
    original_mode = locked.stat().st_mode
    locked.chmod(0)
    try:
        yield config
    finally:
        locked.chmod(original_mode)


@pytest.fixture
def elevation_policy() -> EditorPolicy:
    """The permissions mapped by the unit elevation scenarios."""
    from tests.helpers.elevation import EditorPolicy
    from tests.unit.core.authz._elevation_doubles import CATALOG, WRITE

    return make(EditorPolicy, catalog=CATALOG, elevations={"editor": WRITE}, delegate=WRITE)


@pytest.fixture
def editor_scope(elevation_policy: EditorPolicy) -> ElevableScope:
    """An editor scope resolved with the unit tests' authorization policy."""
    return make(ElevableScope, scope="editor", policy=elevation_policy)


@pytest.fixture
def otel_handler() -> Iterator[CapturedOtelLogs]:
    from opentelemetry.sdk._logs.export import InMemoryLogRecordExporter

    from loom.core.observability.observer.otel import OtelExport

    exporter = InMemoryLogRecordExporter()
    identity = make(LogIdentity, environment=Environment.PRODUCTION, **APP)
    handler = OtelExport(
        make(OtelConfig, endpoint=None), service_name=APP["service_name"]
    ).build_log_export(
        identity,
        exporter=exporter,
    )
    yield CapturedOtelLogs(handler=handler, exporter=exporter)
    logging.getLogger().removeHandler(handler)
    handler.close()


@pytest.fixture
def otel_export(otel_handler: CapturedOtelLogs) -> Output:
    configured(JSON_SETTINGS, extra_handlers=[otel_handler.handler], stream=io.StringIO(), **APP)
    exporter = otel_handler.exporter

    def read() -> str:
        otel_handler.handler.flush()
        return "\n".join(
            json.dumps(
                {**item.resource.attributes, **(item.log_record.attributes or {})}, default=str
            )
            for item in exporter.get_finished_logs()
        )

    return make(Output, read=read)


@pytest.fixture
def stdout_json() -> Output:
    stream = io.StringIO()
    configured(JSON_SETTINGS, stream=stream, **APP)
    return make(Output, read=stream.getvalue)


@pytest.fixture
def stdout_text() -> Output:
    stream = io.StringIO()
    configured(TEXT_SETTINGS, environment=Environment.LOCAL, stream=stream, **APP)
    return make(Output, read=stream.getvalue, parse=logfmt_fields)


@pytest.fixture
def output(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> Output:
    if request.param in ("lambda_text", "lambda_json"):
        handler: LambdaLoggerHandler = request.getfixturevalue("runtime_handler")
        monkeypatch.setenv(
            LAMBDA_LOG_FORMAT_VARIABLE, "Text" if request.param == "lambda_text" else "JSON"
        )
        configured(LAMBDA_SETTINGS, **APP)
        return make(Output, read=handler.read)
    return request.getfixturevalue(request.param)


@pytest.fixture
def traced() -> Iterator[tuple[Observability, InMemorySpanExporter]]:
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("acceptance")
    yield Observability([LogLifecycleObserver()], tracer=tracer), exporter
    provider.shutdown()


@pytest.fixture
def rds_signer(monkeypatch: pytest.MonkeyPatch) -> FakeRdsSigner:
    """The ``rds`` client every AWS client source of loom serves."""
    signer = FakeRdsSigner()
    FakeAwsIsland(client=signer).install(monkeypatch)
    return signer


@pytest.fixture
def minutes_pass(monkeypatch: pytest.MonkeyPatch) -> Callable[[int], None]:
    """Freeze ``time.time``; a call sets it that many minutes after the start."""
    start = time.time()

    def move(minutes: int) -> None:
        monkeypatch.setattr(time, "time", lambda: start + minutes * 60)

    move(0)
    return move
