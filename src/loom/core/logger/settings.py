"""The ``observability.log`` settings."""

from __future__ import annotations

import logging
import sys
from collections.abc import Sequence
from enum import StrEnum
from typing import Final, TextIO, assert_never

import msgspec

from loom.core.environment import Environment, process_variables
from loom.core.logger.formats import JsonFormatter, LambdaFormatter, TextFormatter
from loom.core.logger.identity import LogIdentity
from loom.core.logger.install import EXPORT_HANDLER_NAME, HANDLER_NAME
from loom.core.logger.levels import QUIET_LIBRARIES, LogLevel
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret

_OWNED_HANDLERS: Final = frozenset({HANDLER_NAME, EXPORT_HANDLER_NAME})

_LAMBDA_RUNTIME_HANDLER: Final = "LambdaLoggerHandler"
"""Class-name prefix of the Lambda runtime's handlers (awslambdaric 4.2.3), which
cannot be imported."""


class LogFormatName(StrEnum):
    """The formats loom writes its records in."""

    LAMBDA = "lambda"
    JSON = "json"
    TEXT = "text"


class LogSettings(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """How the process writes its log records.

    Attributes:
        format: ``lambda``, ``json`` or ``text``. ``None`` picks ``lambda`` inside
            AWS Lambda, ``json`` in a deployed environment and ``text`` anywhere else.
        level: Minimum level of the root logger, in Lambda too.
        named_levels: Minimum level of the named loggers, over
            :data:`~loom.core.logger.levels.QUIET_LIBRARIES` under the exact same name
            only: ``{"botocore": "INFO"}`` lets botocore's INFO records through again
            and leaves ``boto3`` at WARNING.
        subject_key: The secret loom's security records key the caller's
            ``user.hash`` with (HMAC-SHA256); ``None`` writes no caller at all.
    """

    format: LogFormatName | None = None
    level: LogLevel = LogLevel.INFO
    named_levels: dict[str, LogLevel] = msgspec.field(default_factory=dict)
    subject_key: Secret[str] | None = None

    def format_for(self, environment: Environment) -> LogFormatName:
        """The format name in effect for a process running in *environment*."""
        if self.format is not None:
            return self.format
        if process_variables.is_inside_lambda():
            return LogFormatName.LAMBDA
        return LogFormatName.JSON if environment.is_deployed else LogFormatName.TEXT

    @property
    def logger_levels(self) -> dict[str, LogLevel]:
        """The minimum level of each named logger: the quiet libraries', then the written ones."""
        return {**QUIET_LIBRARIES, **self.named_levels}

    def install(
        self,
        identity: LogIdentity,
        *,
        extra_handlers: Sequence[logging.Handler] = (),
        stream: TextIO | None = None,
    ) -> None:
        """Install the selected log format with *identity* on every record.

        ``json`` and ``text`` write to *stream*, stdout by default, through a handler
        named ``loom``. It and an export handler named ``loom.export`` replace, and
        close, the ones a previous call installed. ``lambda`` gives the runtime's
        handlers loom's JSON line, or writes JSON to *stream* when there is none. The
        root level is always the settings'. Each named logger of
        :attr:`~loom.core.logger.settings.LogSettings.logger_levels`, the quiet libraries
        included, gets its level set, whatever it was before. Each format derives the
        context of a record itself, when it writes it, and holds *identity*, so a
        handler you add without loom's formatter does not see it.

        Args:
            identity: The service and process the records come from, shared by reference
                with the formats; :meth:`~loom.core.logger.identity.LogIdentity.run_as`
                names the runtime once it is known.
            extra_handlers: Handlers loom owns beside the format's, such as the OTEL log
                export, named :data:`EXPORT_HANDLER_NAME`; they render with *identity* themselves.
            stream: Where loom's handler writes; stdout when omitted. A command whose
                stdout carries its result passes stderr.
        """
        root = logging.getLogger()
        stale_handlers = [
            handler
            for handler in root.handlers
            if handler.get_name() in _OWNED_HANDLERS and handler not in extra_handlers
        ]
        for stale in stale_handlers:
            root.removeHandler(stale)
            stale.close()
        for extra in extra_handlers:
            if extra not in root.handlers:
                root.addHandler(extra)
        root.setLevel(self.level)
        match self.format_for(identity.environment):
            case LogFormatName.TEXT:
                _stream_handler(root, TextFormatter(identity=identity), stream)
            case LogFormatName.JSON:
                _stream_handler(root, JsonFormatter(identity=identity), stream)
            case LogFormatName.LAMBDA:
                runtime = [
                    h for h in root.handlers if type(h).__name__.startswith(_LAMBDA_RUNTIME_HANDLER)
                ]
                formatter = LambdaFormatter(
                    json_frames=process_variables.lambda_writes_json_logs(), identity=identity
                )
                for handler in runtime:
                    handler.setFormatter(formatter)
                if not runtime:
                    _stream_handler(root, JsonFormatter(identity=identity), stream)
            case _ as unreachable:
                assert_never(unreachable)
        for name, level in self.logger_levels.items():
            logging.getLogger(name).setLevel(level)


def _stream_handler(
    root: logging.Logger, formatter: logging.Formatter, stream: TextIO | None
) -> None:
    """Put loom's handler with *formatter* on *root*, writing to *stream* or stdout."""
    handler = logging.StreamHandler(sys.stdout if stream is None else stream)
    handler.setFormatter(formatter)
    handler.set_name(HANDLER_NAME)
    root.addHandler(handler)
