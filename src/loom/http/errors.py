"""Maps a coded error to the HTTP reply every inbound surface serves."""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Mapping
from http import HTTPStatus
from typing import Any, ClassVar

from loom.core.errors import (
    BoundaryValidationError,
    CodedError,
    Forbidden,
    InsufficientAuthentication,
    NotFound,
    PostCommitError,
    RateLimited,
    RuleViolationError,
    RuleViolationsError,
)
from loom.core.errors.codes import ErrorCode
from loom.http import asgi
from loom.http.asgi import (
    DEFAULT_WWW_AUTHENTICATE,
    RETRY_AFTER_HEADER,
    WWW_AUTHENTICATE_HEADER,
    HttpErrorResponse,
)
from loom.http.auth.errors import InvalidCredentials
from loom.http.event import HttpEvent, HttpKey

__all__ = ["HttpErrorMapper"]

_DESCRIPTION_MAX_LENGTH = 256
INTERNAL_ERROR_MESSAGE = "An unexpected error occurred"
"""The fixed text of a ``5xx`` that does not opt into showing its own."""
_UNAVAILABLE_MESSAGE = "The service is temporarily unavailable"
_logger = logging.getLogger(__name__)
_FieldProjection = Callable[[Any], dict[str, Any]]


class HttpErrorMapper:
    """Maps ``CodedError`` subclasses to framework-neutral :class:`HttpErrorResponse` values.

    Uses the ``code`` discriminator on each ``CodedError`` to select the
    appropriate HTTP status code.  The response body always includes
    ``code``, ``message``, and ``trace_id``.  A ``5xx`` body carries a fixed
    message instead of the error's, which may name hosts, databases or
    stores.  Additional fields are added per error type:

    - :class:`~loom.core.errors.NotFound` → ``entity``, ``id``
    - :class:`~loom.core.errors.Forbidden` → ``reason`` and ``missing``, each only
      when the refusal carries it
    - :class:`~loom.core.errors.RuleViolationError` → ``field``
    - :class:`~loom.core.errors.RuleViolationsError` → ``violations``
    - :class:`~loom.core.errors.BoundaryValidationError` → ``violations``
      (``422``; a schema failure, distinct from a rule failure; ``400`` under
      ``query_validation``, since RFC 9110 §15.5.21 defines ``422`` over
      request content and a query string is not content)
    - :class:`~loom.core.errors.RateLimited` → ``429`` with a ``Retry-After``
      header carrying its whole seconds
    - :class:`~loom.http.auth.errors.InvalidCredentials` → ``401`` with the
      error's explicit challenge, when supplied
    - :class:`~loom.core.errors.InsufficientAuthentication` → ``401`` with the
      RFC 9470 step-up challenge (``error="insufficient_user_authentication"``,
      ``error_description``, and ``max_age`` / ``acr_values`` when given)
    - :class:`~loom.core.errors.PostCommitError` → ``committed``
      (``500``; ``true`` when a unit of work committed, so a retry would
      repeat the write, ``false`` when the execution held none)

    Unknown error codes default to ``500 Internal Server Error``.

    An application error may opt into the answer instead of raising
    ``HTTPException`` from domain code. Set these on the class or the
    instance; leaving them unset keeps the behaviour above:

    - ``http_status``: a 4xx or 5xx status (an :class:`~http.HTTPStatus` or
      its int), or ``None`` to keep the code table. Any other value is a
      misdeclaration.
    - ``public_detail``: extra fields merged into the detail. A key this
      mapper already set (``code``, ``message``, ``trace_id``, and the
      type-specific ones) is a misdeclaration and does not replace it.
    - ``public_message``: when ``True``, a 5xx shows the error's own
      message. The default ``False`` keeps the fixed 5xx text.

    A misdeclaration is logged and answered as ``500`` with the error's
    code, the fixed message and the trace id, and no extra fields.
    :meth:`response_for` does not raise for one.

    Example::

        mapper = HttpErrorMapper()
        try:
            ...
        except CodedError as exc:
            response = mapper.response_for(exc)
    """

    _STATUS: ClassVar[dict[str, HTTPStatus]] = {
        ErrorCode.NOT_FOUND: HTTPStatus.NOT_FOUND,
        ErrorCode.UNAUTHENTICATED: HTTPStatus.UNAUTHORIZED,
        ErrorCode.INSUFFICIENT_AUTHENTICATION: HTTPStatus.UNAUTHORIZED,
        ErrorCode.FORBIDDEN: HTTPStatus.FORBIDDEN,
        ErrorCode.CONFLICT: HTTPStatus.CONFLICT,
        ErrorCode.RULE_VIOLATIONS: HTTPStatus.UNPROCESSABLE_ENTITY,
        ErrorCode.RULE_VIOLATION: HTTPStatus.UNPROCESSABLE_ENTITY,
        ErrorCode.BOUNDARY_VALIDATION: HTTPStatus.UNPROCESSABLE_ENTITY,
        ErrorCode.QUERY_VALIDATION: HTTPStatus.BAD_REQUEST,
        ErrorCode.UNSUPPORTED_FORMAT: HTTPStatus.BAD_REQUEST,
        ErrorCode.UNSUPPORTED_QUERY: HTTPStatus.BAD_REQUEST,
        ErrorCode.RATE_LIMITED: HTTPStatus.TOO_MANY_REQUESTS,
        ErrorCode.SYSTEM_ERROR: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.SERVICE_UNAVAILABLE: HTTPStatus.SERVICE_UNAVAILABLE,
        ErrorCode.POST_COMMIT_FAILURE: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.FOREIGN_SESSION: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.INVOCATION_SCOPE_FOREIGN_TASK: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.STORES_NOT_COMMITTED: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.UOW_INSIDE_SCOPE: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.UNDECLARED_STORE_WRITE: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.UNCOMPOSED_STORE: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.STORE_NOT_OPENED: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.SECRET_NOT_GRANTED: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.NESTED_IDENTITY_MISMATCH: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.NESTED_ELEVATION: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.MALFORMED_JOB_MESSAGE: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.UNKNOWN_JOB: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.JOB_TIMEOUT: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.JOB_FAILED: HTTPStatus.INTERNAL_SERVER_ERROR,
        ErrorCode.BOUNDARY_TYPE_UNSUPPORTED: HTTPStatus.INTERNAL_SERVER_ERROR,
    }

    _TYPED_FIELDS: ClassVar[tuple[tuple[type[CodedError], _FieldProjection], ...]] = (
        (
            NotFound,
            lambda error: {
                asgi.ErrorField.ENTITY: error.entity,
                asgi.ErrorField.ID: error.id,
            },
        ),
        (
            Forbidden,
            lambda error: {
                **({asgi.ErrorField.REASON: error.reason} if error.reason is not None else {}),
                **({asgi.ErrorField.MISSING: list(error.missing)} if error.missing else {}),
            },
        ),
        (RuleViolationError, lambda error: {asgi.ErrorField.FIELD: error.field}),
        (
            RuleViolationsError,
            lambda error: {
                asgi.ErrorField.VIOLATIONS: [
                    {
                        asgi.ErrorField.FIELD: violation.field,
                        asgi.ErrorField.MESSAGE: violation.message,
                    }
                    for violation in error.violations
                ]
            },
        ),
        (
            BoundaryValidationError,
            lambda error: {
                asgi.ErrorField.VIOLATIONS: [
                    {asgi.ErrorField.FIELD: field, asgi.ErrorField.MESSAGE: message}
                    for field, message in error.violations
                ]
            },
        ),
        (PostCommitError, lambda error: {asgi.ErrorField.COMMITTED: error.committed}),
    )

    def response_for(self, error: CodedError) -> HttpErrorResponse:
        """Map a ``CodedError`` to the reply a client receives.

        Args:
            error: Domain or system error raised by the UseCase pipeline.

        Returns:
            :class:`~loom.http.asgi.HttpErrorResponse` with the appropriate
            status and a detail keyed by :class:`~loom.http.asgi.ErrorField`.
            Explicit challenges are mapped into ``WWW-Authenticate``. For a
            plain 401 (such as ``Unauthenticated()``), the transport fills the
            challenge, as the FastAPI exception handlers do. A
            :class:`~loom.core.errors.RateLimited` carries the ``Retry-After``
            delay of RFC 9110 §10.2.3 unless declared as 401. A misdeclared
            status or public detail is the fixed internal error instead,
            and this method does not raise for one.
        """
        try:
            return self._convert(error)
        except _Misdeclared:
            _logger.error(
                HttpEvent.HTTP_ERROR_MISDECLARED,
                extra={HttpKey.ERROR_CLASS: type(error).__qualname__},
                exc_info=True,
            )
            return HttpErrorResponse(
                HTTPStatus.INTERNAL_SERVER_ERROR, error.code, INTERNAL_ERROR_MESSAGE
            )

    @staticmethod
    def public_message(status: int, message: str, *, reveal: bool = False) -> str:
        """Return *message*, or the fixed one a ``5xx`` answers with instead.

        Args:
            status: HTTP status of the answer.
            message: The error's own message.
            reveal: The error's ``public_message`` opt-in. A ``5xx`` shows
                *message* only when it is true.
        """
        if reveal or status < HTTPStatus.INTERNAL_SERVER_ERROR:
            return message
        if status == HTTPStatus.SERVICE_UNAVAILABLE:
            return _UNAVAILABLE_MESSAGE
        return INTERNAL_ERROR_MESSAGE

    def _convert(self, error: CodedError) -> HttpErrorResponse:
        status = self._status_for(error)
        message = self.public_message(status, error.message, reveal=error.public_message is True)
        code = error.code
        typed = self._typed_fields(error)
        public = self._public_detail(error, typed_keys=typed.keys())
        fields = tuple({**typed, **public}.items())
        return HttpErrorResponse(status, code, message, self._headers(error, status), fields)

    def _status_for(self, error: CodedError) -> HTTPStatus:
        """Return the error's declared status, or the one its code maps to.

        A declared bare int is normalised with :class:`HTTPStatus`, so ``401``
        is :attr:`HTTPStatus.UNAUTHORIZED`. ``bool`` is not a status, and
        neither is an unassigned code nor one below ``400``.
        """
        declared = error.http_status
        if declared is None:
            return self._STATUS.get(error.code, HTTPStatus.INTERNAL_SERVER_ERROR)
        if isinstance(declared, int) and declared >= HTTPStatus.BAD_REQUEST:
            try:
                return HTTPStatus(declared)
            except ValueError:
                pass
        raise _Misdeclared("http_status is not a registered 4xx or 5xx status")

    @classmethod
    def _typed_fields(cls, error: CodedError) -> dict[str, Any]:
        """Return the detail fields of every typed error *error* is, in table order.

        An error class may combine several of these types, and then carries
        the fields of each; a later type's field replaces an earlier one's.
        """
        fields: dict[str, Any] = {}
        for error_type, project in cls._TYPED_FIELDS:
            if isinstance(error, error_type):
                fields.update(project(error))
        return fields

    @staticmethod
    def _public_detail(error: CodedError, *, typed_keys: Collection[str]) -> Mapping[str, Any]:
        """Return a snapshot of the error's ``public_detail``.

        Its keys are read once, without asking the mapping or its iterator for
        a length, and checked before any value is read.
        A public field may not replace a reserved or type-specific field.
        Keys are compared as text, so enum keys match.
        """
        try:
            extra = error.public_detail()
        except Exception as exc:
            raise _Misdeclared(f"public_detail raised {type(exc).__name__}") from None
        if not isinstance(extra, Mapping):
            raise _Misdeclared("public_detail did not return a mapping")
        keys = [key for key in extra]  # noqa: C416
        overlap = HttpErrorResponse.reserved_fields(keys) | set(keys).intersection(typed_keys)
        if overlap:
            names = ", ".join(sorted(overlap))
            raise _Misdeclared(f"public_detail overrides a field the mapper owns: {names}")
        return {key: extra[key] for key in keys}

    def _headers(self, error: CodedError, status: HTTPStatus) -> tuple[tuple[str, str], ...]:
        if isinstance(error, InsufficientAuthentication):
            return ((WWW_AUTHENTICATE_HEADER, self._step_up_challenge(error)),)
        if isinstance(error, InvalidCredentials) and error.www_authenticate is not None:
            return ((WWW_AUTHENTICATE_HEADER, error.www_authenticate),)
        if isinstance(error, RateLimited) and status is not HTTPStatus.UNAUTHORIZED:
            return ((RETRY_AFTER_HEADER, str(error.retry_after)),)
        return ()

    @staticmethod
    def _step_up_challenge(error: InsufficientAuthentication) -> str:
        """Build the RFC 9470 §3 challenge.

        The description replaces each character RFC 6750 §3 does not allow in it
        with a space and collapses runs of spaces; an empty result falls back to
        the default message. It is cut at ``_DESCRIPTION_MAX_LENGTH`` characters.
        """
        allowed = "".join(
            char if " " <= char <= "~" and char not in '"\\' else " " for char in error.message
        )
        description = (
            " ".join(allowed.split())[:_DESCRIPTION_MAX_LENGTH].rstrip()
            or InsufficientAuthentication.default_message
        )
        params = [
            'error="insufficient_user_authentication"',
            f'error_description="{description}"',
        ]
        if error.max_age is not None:
            params.append(f'max_age="{error.max_age}"')
        if error.acr_values:
            params.append(f'acr_values="{" ".join(error.acr_values)}"')
        return f"{DEFAULT_WWW_AUTHENTICATE} {', '.join(params)}"


class _Misdeclared(Exception):
    """An error's HTTP declaration cannot be published."""

    def __init__(self, problem: str) -> None:
        self.problem = problem
        super().__init__(problem)
