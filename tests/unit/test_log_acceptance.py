"""Acceptance table: every log output against the logging requirements.

Each test is one cell: an output loom writes to, crossed with one requirement,
driven through the real pipeline (``LogSettings.install``, the real formatters, the
OpenTelemetry Logs API handler and exporters).

The Lambda row uses a stand-in for the runtime's handler, because ``awslambdaric``
is not a dependency: its class name and text layout copy the runtime's Text format.
The runtime's JSON format is not reproduced, so it has no row yet.
"""

from __future__ import annotations

import io
import json
import logging
from dataclasses import dataclass

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from loom.core.environment_variables import LAMBDA_LOG_FORMAT_VARIABLE
from loom.core.errors.base import DomainError
from loom.core.errors.codes import ErrorCode
from loom.core.log_names import LogField
from loom.core.logger import log_context
from loom.core.logger.formats import JsonFormatter
from loom.core.model.redaction import MASK, Dsn, RedactedMap, Secret
from loom.core.observability.event import Scope
from loom.core.observability.observability import Observability
from loom.core.tracing.context import active_trace_id
from loom.testing import make
from tests.helpers.loggers import (
    APP,
    JSON_SETTINGS,
    LAMBDA_SETTINGS,
    CapturedOtelLogs,
    LambdaLoggerHandler,
    Output,
    configured,
    raised,
)

CANARY = "CANARY-ROW-VALUE-4711"
"""Data a driver puts in an exception message: it must not become a field loom writes."""

STACK_HEAD = "Traceback (most recent call last)"

_DOMAIN_ERROR = "loom.core.errors.base.DomainError"

_LOGGER = logging.getLogger("acceptance")

pytestmark = pytest.mark.filterwarnings("error::DeprecationWarning")


@dataclass(frozen=True, slots=True)
class _Card:
    number: str


def _failure() -> DomainError:
    """A loom error whose message carries data, raised so that it has a traceback."""
    return raised(DomainError(f"row {CANARY} rejected", code=ErrorCode.NOT_FOUND))


OUTPUT_NAMES = ("stdout_json", "stdout_text", "lambda_text", "lambda_json", "otel_export")
OUTPUTS = pytest.mark.parametrize("output", OUTPUT_NAMES, ids=OUTPUT_NAMES, indirect=True)


class TestFieldsSurvive:
    """Requirement 1: a record's fields reach every output."""

    @OUTPUTS
    def test_a_field_reaches_the_output(self, output: Output) -> None:
        _LOGGER.info("order_accepted", extra={LogField.ATTEMPT: 3})

        assert str(output.fields()[LogField.ATTEMPT]) == "3"


class TestContextDerivedAtWrite:
    """Requirement 4: every output derives the context, trace and identity itself."""

    @OUTPUTS
    def test_a_record_carries_the_running_context_the_trace_and_the_identity(
        self, output: Output
    ) -> None:
        with log_context({LogField.JOB: "PlaceOrder"}), active_trace_id("trace-7"):
            _LOGGER.info("order_accepted")

        expected = {
            LogField.JOB: "PlaceOrder",
            LogField.TRACE_ID: "trace-7",
            LogField.SERVICE_NAME: "billing",
            LogField.SERVICE_VERSION: "2.4.0",
            LogField.RUNTIME: "cli",
        }
        assert expected.items() <= output.fields().items()

    def test_reconfiguring_twice_does_not_duplicate_the_export(
        self, otel_export: Output, otel_handler: CapturedOtelLogs
    ) -> None:
        configured(JSON_SETTINGS, extra_handlers=[otel_handler.handler], **APP)

        _LOGGER.info("order_accepted")

        otel_handler.handler.flush()
        assert len(otel_handler.exporter.get_finished_logs()) == 1


class TestValuesRendered:
    """Requirement 1: a value reaches every output rendered, a secret from any carrier none."""

    @OUTPUTS
    @pytest.mark.parametrize(
        ("secret", "shown"),
        [
            (Secret(CANARY), MASK),
            (Dsn(f"postgresql://app:{CANARY}@db/orders"), f"postgresql://app:{MASK}@db/orders"),
            (RedactedMap({"password": CANARY}), MASK),
        ],
        ids=["secret", "dsn", "config"],
    )
    def test_a_secret_never_reaches_the_output(
        self, output: Output, secret: object, shown: str
    ) -> None:
        with log_context({LogField.USE_CASE: secret}):
            _LOGGER.info("order_accepted", extra={LogField.ATTEMPT: secret})

        assert output.fields()[LogField.ATTEMPT] == shown
        assert CANARY not in output.read()

    @OUTPUTS
    def test_an_object_is_its_type_name_never_its_repr(self, output: Output) -> None:
        _LOGGER.info("order_accepted", extra={LogField.ATTEMPT: make(_Card, number=CANARY)})

        assert output.fields()[LogField.ATTEMPT] == "_Card"
        assert CANARY not in output.read_fields()

    def test_a_value_cannot_forge_a_text_field(self, stdout_text: Output) -> None:
        forged = "v w=1 loom.forged=evil"

        _LOGGER.info("order_accepted", extra={LogField.ATTEMPT: forged})

        fields = stdout_text.fields()
        assert fields[LogField.ATTEMPT] == forged
        assert {"w", "loom.forged"}.isdisjoint(fields)


class TestSpanCorrelation:
    """A record written inside a recording OpenTelemetry span names the span."""

    def test_the_export_carries_the_active_span_as_its_context_not_as_attributes(
        self, otel_export: Output, otel_handler: CapturedOtelLogs
    ) -> None:
        with TracerProvider().get_tracer("acceptance").start_as_current_span("work") as span:
            _LOGGER.info("order_accepted")

        otel_handler.handler.flush()
        (item,) = otel_handler.exporter.get_finished_logs()
        assert item.log_record.span_id == span.get_span_context().span_id
        attributes = item.log_record.attributes or {}
        assert {LogField.TRACE_ID, LogField.SPAN_ID, LogField.SERVICE_NAME}.isdisjoint(attributes)
        assert item.resource.attributes["service.name"] == "billing"

    def test_a_stdout_line_outside_a_span_has_no_span_id(self, stdout_json: Output) -> None:
        _LOGGER.info("order_accepted")

        assert LogField.SPAN_ID not in stdout_json.fields()

    def test_a_stdout_line_inside_a_span_carries_its_span_id(self, stdout_json: Output) -> None:
        with TracerProvider().get_tracer("acceptance").start_as_current_span("work") as span:
            _LOGGER.info("order_accepted")

        assert stdout_json.fields()[LogField.SPAN_ID] == format(
            span.get_span_context().span_id, "016x"
        )


class TestDeveloperHandlers:
    """Any handler sees the raw record, before or after loom's."""

    def test_a_handler_before_or_after_loom_sees_the_value_as_passed(self) -> None:
        card = make(_Card, number=CANARY)
        attempt_repr = logging.Formatter(f"%({LogField.ATTEMPT.value})r", validate=False)
        before, after = logging.StreamHandler(io.StringIO()), logging.StreamHandler(io.StringIO())
        before.setFormatter(attempt_repr)
        after.setFormatter(attempt_repr)
        logging.getLogger().addHandler(before)
        configured(JSON_SETTINGS, stream=io.StringIO())
        logging.getLogger().addHandler(after)

        _LOGGER.info("order_accepted", extra={LogField.ATTEMPT: card})

        assert before.stream.getvalue() == after.stream.getvalue() == f"{card!r}\n"


class TestJsonFormatterAlone:
    """A formatter on a handler loom did not install still writes the failure."""

    def test_a_plain_handler_keeps_the_type_and_the_stack(self) -> None:
        stream = io.StringIO()
        plain = logging.StreamHandler(stream)
        plain.setFormatter(JsonFormatter())
        logging.getLogger().addHandler(plain)

        _LOGGER.error("order_failed", exc_info=_failure())

        entry = json.loads(stream.getvalue())
        assert entry[LogField.EXCEPTION_TYPE] == _DOMAIN_ERROR
        assert STACK_HEAD in entry[LogField.EXCEPTION_STACKTRACE]


class TestFailureIdentity:
    """Requirement 2: a failure's type and code are written."""

    @OUTPUTS
    def test_the_type_and_the_code_of_a_loom_error_are_written(self, output: Output) -> None:
        _LOGGER.error("order_failed", exc_info=_failure())

        written = {LogField.EXCEPTION_TYPE: _DOMAIN_ERROR, LogField.ERROR_CODE: "not_found"}
        assert written.items() <= output.fields().items()


class TestLambdaFrames:
    """Under the JSON log format the runtime's handler frames each record as JSON."""

    def test_every_record_states_the_json_frame_of_its_level(
        self, runtime_handler: LambdaLoggerHandler, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(LAMBDA_LOG_FORMAT_VARIABLE, "JSON")
        configured(LAMBDA_SETTINGS, **APP)
        _LOGGER.info("order_accepted")
        _LOGGER.log(25, "order_noticed")
        _LOGGER.error("order_failed", exc_info=_failure())

        assert runtime_handler.frames == [
            bytes.fromhex("a55a000e"),
            bytes.fromhex("a55a000e"),
            bytes.fromhex("a55a0016"),
        ]
        assert all(line.endswith("}\n") for line in runtime_handler.lines)

    def test_under_text_the_runtime_keeps_its_text_frames(
        self, runtime_handler: LambdaLoggerHandler, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(LAMBDA_LOG_FORMAT_VARIABLE, "Text")
        configured(LAMBDA_SETTINGS, **APP)
        _LOGGER.info("order_accepted")

        assert runtime_handler.frames == [None]


class TestStackOnce:
    """A failure writes one traceback at the handler that catches it."""

    @OUTPUTS
    def test_a_failure_writes_one_stack(self, output: Output) -> None:
        _LOGGER.error("order_failed", exc_info=_failure())

        assert output.read().count(STACK_HEAD) == 1


class TestNoMessageField:
    """Requirement 3: loom never writes an exception's message as a field of its own."""

    @OUTPUTS
    def test_the_message_of_a_failure_is_not_a_field(self, output: Output) -> None:
        _LOGGER.error("order_failed", exc_info=_failure())

        assert CANARY not in output.read_fields()


def _fail_a_scope(observability: Observability) -> None:
    with pytest.raises(DomainError), observability.span(Scope.USE_CASE, "PlaceOrder"):
        raise _failure()


class TestScopeFailure:
    """Requirements 2 and 3 for the record and the span a failing scope writes."""

    def test_the_scope_record_does_not_carry_the_message(
        self, traced: tuple[Observability, InMemorySpanExporter], stdout_json: Output
    ) -> None:
        _fail_a_scope(traced[0])

        assert CANARY not in stdout_json.read_fields()

    def test_the_scope_record_carries_type_and_code(
        self, traced: tuple[Observability, InMemorySpanExporter], stdout_json: Output
    ) -> None:
        _fail_a_scope(traced[0])

        fields = stdout_json.fields()
        assert fields[LogField.ERROR_TYPE] == _DOMAIN_ERROR
        assert fields[LogField.ERROR_CODE] == ErrorCode.NOT_FOUND.value

    def test_the_span_names_the_type_and_the_code(
        self, traced: tuple[Observability, InMemorySpanExporter]
    ) -> None:
        _fail_a_scope(traced[0])

        (span,) = traced[1].get_finished_spans()
        assert span.status.description == f"{_DOMAIN_ERROR} ({ErrorCode.NOT_FOUND.value})"
        assert [dict(e.attributes or {}) for e in span.events] == [
            {LogField.EXCEPTION_TYPE: _DOMAIN_ERROR, LogField.ERROR_CODE: ErrorCode.NOT_FOUND.value}
        ]

    def test_the_span_does_not_carry_the_message(
        self, traced: tuple[Observability, InMemorySpanExporter]
    ) -> None:
        _fail_a_scope(traced[0])

        (span,) = traced[1].get_finished_spans()
        exported = [span.status.description, *(dict(e.attributes or {}) for e in span.events)]
        assert CANARY not in json.dumps(exported, default=str)
