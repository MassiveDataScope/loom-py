"""Stdlib logging doubles: a handler that keeps records, a caplog view, the caller's key."""

from __future__ import annotations

import hmac
import json
import logging
import shlex
import traceback
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, TextIO, TypedDict, TypeVar

import pytest
from opentelemetry.sdk._logs.export import InMemoryLogRecordExporter

from loom.core.environment import Environment
from loom.core.environment_variables import LAMBDA_FUNCTION_VARIABLE
from loom.core.log_names import LogField, SubKey
from loom.core.logger.formats import RecordFields
from loom.core.logger.identity import LogIdentity
from loom.core.logger.levels import QUIET_LIBRARIES, LogLevel
from loom.core.logger.settings import LogFormatName, LogSettings
from loom.core.logger.subject import SubjectHasher
from loom.core.model.redaction import Secret
from loom.core.observability.observer.otel import OtelLogHandler
from loom.testing import make

ErrorT = TypeVar("ErrorT", bound=BaseException)

SUBJECT_KEY = "acme-subject-key"
"""The ``observability.log.subject_key`` of the tests that key the caller."""


def user_hash(subject: str) -> str:
    """The ``user.hash`` of *subject* under :data:`SUBJECT_KEY`, computed apart from loom."""
    subject_bytes = subject.encode("utf-8", "surrogatepass")
    return hmac.new(SUBJECT_KEY.encode(), subject_bytes, "sha256").hexdigest()[:32]


@pytest.fixture(autouse=True)
def keyless_subject_hasher() -> Iterator[None]:
    """Start every test keyless and already warned, and give the process its hasher back.

    A process that never installed one cannot be restored through the public API: it comes
    back keyless.
    """
    process_hasher = SubjectHasher.installed()
    SubjectHasher().install()
    yield
    process_hasher.install()


def a_record(
    *,
    msg: object = "billing.invoice_issued",
    severity: int = logging.INFO,
    name: str = "billing.invoices",
    args: tuple[object, ...] = (),
    failure: BaseException | None = None,
    **extra: object,
) -> logging.LogRecord:
    """A record of logger *name*, with *failure* as its ``exc_info`` and *extra* as its fields."""
    exc_info = None if failure is None else (type(failure), failure, failure.__traceback__)
    record = logging.LogRecord(
        name, severity, "billing/invoices.py", 7, msg, args, exc_info, "emit"
    )
    record.__dict__.update(extra)
    return record


def raised(error: ErrorT) -> ErrorT:
    """*error* after it was raised and caught, so that it carries a traceback."""
    try:
        raise error
    except type(error):
        return error


def configured(
    settings: LogSettings,
    *,
    environment: Environment = Environment.PRODUCTION,
    extra_handlers: Sequence[logging.Handler] = (),
    service_name: str | None = None,
    service_version: str | None = None,
    stream: TextIO | None = None,
) -> LogIdentity:
    """Configure logging as a process of *environment* and give back the identity it shares."""
    identity = make(
        LogIdentity,
        environment=environment,
        service_name=service_name,
        service_version=service_version,
    )
    settings.install(identity, extra_handlers=extra_handlers, stream=stream)
    return identity


def install_subject_key() -> None:
    """Key the caller of security records with :data:`SUBJECT_KEY` until the test ends."""
    SubjectHasher(Secret(SUBJECT_KEY)).install()


class CapturingHandler(logging.Handler):
    """Keeps the records it is given, and each one's fields rendered as it was emitted.

    The fields and the stack are derived in the context that emitted the record, as an
    output of loom does; ``named`` reads the fields back by event.

    Args:
        identity: The identity the records are rendered with; none writes no identity.
    """

    def __init__(self, identity: LogIdentity | None = None) -> None:
        super().__init__()
        self.identity = identity
        self.records: list[logging.LogRecord] = []
        self.rendered: list[tuple[str, dict[str, object]]] = []
        self.stacks: list[str | None] = []

    def emit(self, record: logging.LogRecord) -> None:
        view = RecordFields(record, self.identity)
        self.records.append(record)
        self.rendered.append((record.getMessage(), view.fields()))
        self.stacks.append(view.stack)

    @property
    def fields(self) -> list[dict[str, object]]:
        """The rendered fields of every record, in order."""
        return [fields for _, fields in self.rendered]

    def named(self, event: str) -> list[dict[str, object]]:
        """The rendered fields of every record whose message is exactly *event*, in order."""
        return [fields for message, fields in self.rendered if message == event]


@pytest.fixture
def rendering() -> CapturingHandler:
    """A handler on the root logger that keeps what reaches it, its fields rendered."""
    handler = CapturingHandler()
    logging.getLogger().addHandler(handler)
    return handler


class LambdaLoggerHandler(CapturingHandler):
    """Stand-in for the Lambda runtime's handler (awslambdaric 4.2.3), named like it.

    As the runtime's framed handler does, it formats each record, then reads the
    frame type the record states. It starts with the runtime's Text layout.
    """

    def __init__(self) -> None:
        super().__init__()
        self.setFormatter(logging.Formatter("[%(levelname)s]\t%(message)s\n"))
        self.lines: list[str] = []
        self.frames: list[bytes | None] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))
        self.frames.append(getattr(record, "_frame_type", None))
        super().emit(record)

    def read(self) -> str:
        return "".join(self.lines)


@pytest.fixture
def runtime_handler(monkeypatch: pytest.MonkeyPatch) -> LambdaLoggerHandler:
    """The Lambda runtime's handler on the root logger, in a process that runs as a function."""
    monkeypatch.setenv(LAMBDA_FUNCTION_VARIABLE, "billing-handler")
    runtime = LambdaLoggerHandler()
    logging.getLogger().addHandler(runtime)
    return runtime


class CapturedLog:
    """The events a logger put in a test's ``caplog``, as ``(event, fields)`` pairs.

    The event is the record's message; the fields are what the call passed as ``extra``.

    Args:
        caplog: The fixture that captured the records.
        logger: The name of the logger whose events are read; every logger when ``None``.
    """

    def __init__(self, caplog: pytest.LogCaptureFixture, logger: str | None = None) -> None:
        self._caplog = caplog
        self._logger = logger

    @property
    def events(self) -> list[tuple[str, dict[str, Any]]]:
        """Each event logged so far, in order, with the fields it carried."""
        return [(record.getMessage(), logged_fields(record)) for record in self._records()]

    def exception_types(self, event: str) -> list[type[BaseException] | None]:
        """The type of the ``exc_info`` each record logged exactly as *event* carries, in order."""
        return [
            record.exc_info[0] if record.exc_info else None
            for record in self._records()
            if record.getMessage() == event
        ]

    @property
    def entries(self) -> list[tuple[str, int, dict[str, Any], str]]:
        """Each record as event, level, fields and the message of its exception, if any."""
        return [
            (
                record.getMessage(),
                record.levelno,
                logged_fields(record),
                str(record.exc_info[1]) if record.exc_info else "",
            )
            for record in self._records()
        ]

    def _records(self) -> list[logging.LogRecord]:
        return [
            record
            for record in self._caplog.records
            if self._logger is None or record.name == self._logger
        ]

    @property
    def messages(self) -> list[str]:
        """The event of each call so far, in order."""
        return [event for event, _ in self.events]

    @property
    def errors(self) -> list[tuple[str, dict[str, Any]]]:
        """Each event logged at ERROR or above, in order, with the fields it carried."""
        return [
            (record.getMessage(), logged_fields(record))
            for record in self._records()
            if record.levelno >= logging.ERROR
        ]

    def levels(self, event: str) -> list[int]:
        """The level of every record logged exactly as *event*, in order."""
        return [record.levelno for record in self._records() if record.getMessage() == event]

    def named(self, event: str) -> list[dict[str, Any]]:
        """The fields of every event logged exactly as *event*, in order."""
        return [fields for logged, fields in self.events if logged == event]

    def rendered(self, event: str | None = None) -> list[str]:
        """Each record's event and fields as loom's formats lay them out; only those of *event*."""
        return [
            f"{record.getMessage()} {RecordFields(record).fields()}"
            for record in self._records()
            if event is None or record.getMessage() == event
        ]

    @property
    def rendered_text(self) -> str:
        """Every record as :meth:`rendered` lays it out, one per line."""
        return "\n".join(self.rendered())

    @property
    def exception_text(self) -> str:
        """The traceback of every record that carries an exception, one after another."""
        return "".join(
            "".join(traceback.format_exception(*record.exc_info))
            for record in self._records()
            if record.exc_info is not None and record.exc_info[0] is not None
        )


def logged_fields(record: logging.LogRecord) -> dict[str, Any]:
    """Each field *record* carries as it is on the record, keys as text but a ``SubKey``."""
    return {
        (key if isinstance(key, SubKey) else str(key)): value
        for key, value in RecordFields(record).extras().items()
    }


@contextmanager
def root_logger_kept() -> Iterator[logging.Logger]:
    """Lend the root logger, then give back its level, handlers and quiet libraries."""
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    libraries = {name: logging.getLogger(name).level for name in QUIET_LIBRARIES}
    try:
        yield root
    finally:
        root.handlers[:] = handlers
        root.setLevel(level)
        for name, kept_level in libraries.items():
            logging.getLogger(name).setLevel(kept_level)


__all__ = [
    "CapturedLog",
    "CapturingHandler",
    "a_record",
    "configured",
    "install_subject_key",
    "logged_fields",
    "raised",
    "root_logger_kept",
]


class _AcceptanceService(TypedDict):
    service_name: str
    service_version: str


APP: _AcceptanceService = {"service_name": "billing", "service_version": "2.4.0"}
JSON_SETTINGS = make(LogSettings, format=LogFormatName.JSON, level=LogLevel.INFO)
TEXT_SETTINGS = make(LogSettings, format=LogFormatName.TEXT, level=LogLevel.INFO)
LAMBDA_SETTINGS = make(LogSettings, format=LogFormatName.LAMBDA, level=LogLevel.INFO)


def logfmt_fields(line: str) -> dict[str, object]:
    """The ``key=value`` tokens of a text line after its time, level, logger and message."""
    return dict(token.split("=", 1) for token in shlex.split(line)[4:])


@dataclass(frozen=True, slots=True)
class Output:
    """Text and structured fields captured from one logging destination."""

    read: Callable[[], str]
    parse: Callable[[str], dict[str, object]] = json.loads

    def read_fields(self) -> str:
        if self.parse is logfmt_fields:
            return "\n".join(
                line for line in self.read().splitlines() if not line.startswith("  | ")
            )
        entries = [json.loads(line) for line in self.read().splitlines() if line.strip()]
        for entry in entries:
            entry.pop(LogField.EXCEPTION_STACKTRACE, None)
        return "\n".join(json.dumps(entry) for entry in entries)

    def fields(self) -> dict[str, object]:
        return self.parse(self.read_fields().splitlines()[-1])


@dataclass(frozen=True, slots=True)
class CapturedOtelLogs:
    """The export of the test: its handler and what it exported."""

    handler: OtelLogHandler
    exporter: InMemoryLogRecordExporter
