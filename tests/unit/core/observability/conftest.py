"""Fixtures of the observability tests."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from dataclasses import dataclass

import pytest
from opentelemetry.exporter.otlp.proto.http import _log_exporter
from opentelemetry.sdk._logs.export import InMemoryLogRecordExporter

from loom.core.config.observability import OtelConfig
from loom.core.environment import Environment
from loom.core.logger import LogIdentity
from loom.core.logger.install import EXPORT_HANDLER_NAME
from loom.core.observability.observer.otel import OtelExport, OtelLogHandler
from loom.testing import make


@dataclass(frozen=True)
class LogExport:
    """The OTEL log export of the test: its handler and what it exported."""

    handler: OtelLogHandler
    exporter: InMemoryLogRecordExporter

    def exported(self) -> dict[object, dict[str, object]]:
        """The attributes of each record exported so far by its body, after flushing."""
        self.handler.flush()
        return {
            finished.log_record.body: dict(finished.log_record.attributes or {})
            for finished in self.exporter.get_finished_logs()
        }


@pytest.fixture
def log_export() -> Iterator[LogExport]:
    """An OTEL log export into memory, shut down when the test ends."""
    exporter = InMemoryLogRecordExporter()
    handler = OtelExport(
        make(OtelConfig, endpoint=None), service_name="loom-test"
    ).build_log_export(
        make(LogIdentity, environment=Environment.TEST),
        exporter=exporter,
    )
    yield make(LogExport, handler=handler, exporter=exporter)
    handler.close()


@pytest.fixture
def configured_log_export(monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[[], LogExport]]:
    """The OTEL log export ``Observability.from_config`` installs, into memory."""
    built: list[InMemoryLogRecordExporter] = []

    def build(**_options: object) -> InMemoryLogRecordExporter:
        built.append(InMemoryLogRecordExporter())
        return built[-1]

    monkeypatch.setattr(_log_exporter, "OTLPLogExporter", build)

    def installed() -> LogExport:
        (handler,) = [
            h for h in logging.getLogger().handlers if h.get_name() == EXPORT_HANDLER_NAME
        ]
        assert isinstance(handler, OtelLogHandler)
        return make(LogExport, handler=handler, exporter=built[-1])

    yield installed
    installed().handler.close()
