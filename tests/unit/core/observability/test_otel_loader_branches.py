"""In-process cover for the on-demand OTLP exporter loaders.

The loaders import inside the function body, so their failure branches are
reachable without a subprocess: blocking the exporter module on ``meta_path``
is enough.  The subprocess tests in ``test_optional_otel_sdk`` exercise the
same branches end to end, but coverage cannot see into a subprocess, so the
guards would read as untested.
"""

from __future__ import annotations

import importlib
import importlib.abc
import sys
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

import pytest

from loom.core.config.observability import OtelConfig
from loom.core.errors import InvalidValue
from loom.core.model.redaction import Dsn
from loom.core.observability.observer.otel import OtelExport
from loom.core.plugins.optional import MissingExtraError
from loom.testing import make

_GRPC = "opentelemetry.exporter.otlp.proto.grpc"
_HTTP = "opentelemetry.exporter.otlp.proto.http"
_PROTOCOLS = pytest.mark.parametrize(
    ("protocol", "package"), [("grpc", _GRPC), ("http/protobuf", _HTTP)], ids=["grpc", "http"]
)


class _Blocker(importlib.abc.MetaPathFinder):
    """Refuse the named module prefixes, as an absent install would."""

    def __init__(self, prefixes: Sequence[str]) -> None:
        self._prefixes = tuple(prefixes)

    def find_spec(self, fullname: str, path: Any = None, target: Any = None) -> None:
        if any(fullname == p or fullname.startswith(f"{p}.") for p in self._prefixes):
            raise ImportError(f"blocked by test: {fullname}")
        return None


@contextmanager
def _without(*prefixes: str) -> Iterator[None]:
    blocker = _Blocker(prefixes)
    evicted = {n: m for n, m in sys.modules.items() if n.startswith(prefixes)}
    for name in evicted:
        del sys.modules[name]
    sys.meta_path.insert(0, blocker)
    try:
        yield
    finally:
        sys.meta_path.remove(blocker)
        sys.modules.update(evicted)


class TestExporterLoader:
    @pytest.mark.parametrize("signal", ["span", "log"], ids=["span", "log"])
    @_PROTOCOLS
    def test_reports_the_missing_exporter_extra(
        self, signal: str, protocol: str, package: str
    ) -> None:
        with _without(package), pytest.raises(MissingExtraError, match="etl-otel") as excinfo:
            OtelExport._exporter_class(signal, protocol)
        assert isinstance(excinfo.value.__cause__, ImportError)

    def test_rejects_an_unsupported_protocol_without_importing(self) -> None:
        with pytest.raises(InvalidValue):
            OtelExport._exporter_class("log", "thrift")

    @_PROTOCOLS
    @pytest.mark.parametrize(
        ("signal", "exporter"),
        [("span", "trace_exporter.OTLPSpanExporter"), ("log", "_log_exporter.OTLPLogExporter")],
        ids=["span", "log"],
    )
    def test_returns_the_exporter_class_when_installed(
        self, signal: str, protocol: str, package: str, exporter: str
    ) -> None:
        module, name = exporter.rsplit(".", 1)
        expected = getattr(importlib.import_module(f"{package}.{module}"), name)
        assert OtelExport._exporter_class(signal, protocol) is expected


class TestBuildTracerSdkGuard:
    """``_build_tracer`` resolves the exporter before the SDK, and says so."""

    def test_names_the_missing_sdk_when_the_exporter_is_present(self) -> None:
        config = make(OtelConfig, endpoint=Dsn("http://collector:4318/v1/traces"))
        importlib.import_module(f"{_HTTP}.trace_exporter")
        export = OtelExport(config)
        with _without("opentelemetry.sdk"), pytest.raises(ImportError) as excinfo:
            export.build_tracer()
        assert "opentelemetry-sdk" in str(excinfo.value)

    def test_builds_a_private_provider_when_both_are_present(self) -> None:
        config = make(OtelConfig, endpoint=Dsn("http://collector:4318/v1/traces"))
        tracer, provider = OtelExport(config).build_tracer()
        assert provider is not None
        assert tracer is not None
        provider.shutdown()


class TestLogEndpointResolution:
    """The logs endpoint is derived from the traces one, or overridden."""

    @pytest.mark.parametrize(
        "dsn",
        [
            pytest.param(
                "http://collector:4318/v1/traces", id="derives_the_logs_path_from_a_traces_endpoint"
            ),
            pytest.param(
                "http://collector:4318/v1/logs", id="keeps_an_endpoint_that_already_names_logs"
            ),
            pytest.param("http://collector:4318/", id="appends_the_logs_path_to_a_bare_endpoint"),
        ],
    )
    def test_resolves_the_logs_endpoint(self, dsn: str) -> None:
        config = make(OtelConfig, endpoint=Dsn(dsn))
        assert config.log_endpoint({}) == "http://collector:4318/v1/logs"

    def test_returns_none_without_an_endpoint(self) -> None:
        assert make(OtelConfig, endpoint=None).log_endpoint({}) is None

    def test_prefers_the_logs_specific_environment_override(self) -> None:
        environ = {"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": "http://elsewhere:4318/v1/logs"}
        config = make(OtelConfig, endpoint=Dsn("http://collector:4318/v1/traces"))
        assert config.log_endpoint(environ) == "http://elsewhere:4318/v1/logs"

    def test_prefers_the_logs_specific_protocol_override(self) -> None:
        environ = {"OTEL_EXPORTER_OTLP_LOGS_PROTOCOL": "grpc"}
        assert make(OtelConfig, endpoint=None).log_protocol(environ) == "grpc"
