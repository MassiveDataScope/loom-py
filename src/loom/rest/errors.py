"""HTTP error mapping for REST endpoints."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from http import HTTPStatus
from typing import Any, ClassVar

from fastapi import HTTPException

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
from loom.rest import constants
from loom.rest._asgi import HttpErrorResponse
from loom.rest.constants import BEARER_CHALLENGE, RETRY_AFTER_HEADER, WWW_AUTHENTICATE_HEADER
from loom.rest.event import RestEvent, RestKey

_DESCRIPTION_MAX_LENGTH = 256
INTERNAL_ERROR_MESSAGE = "An unexpected error occurred"
"""The fixed text of a ``5xx`` that does not opt into showing its own."""
_UNAVAILABLE_MESSAGE = "The service is temporarily unavailable"
_logger = logging.getLogger(__name__)
_FieldProjection = Callable[[Any], dict[str, Any]]


class HttpErrorMapper:
    """Maps ``CodedError`` subclasses to FastAPI ``HTTPException`` instances.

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
    :meth:`to_http` does not raise for one.

    Example::

        mapper = HttpErrorMapper()
        try:
            ...
        except CodedError as exc:
            raise mapper.to_http(exc) from exc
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
                constants.ErrorField.ENTITY: error.entity,
                constants.ErrorField.ID: error.id,
            },
        ),
        (
            Forbidden,
            lambda error: {
                **({constants.ErrorField.REASON: error.reason} if error.reason is not None else {}),
                **({constants.ErrorField.MISSING: list(error.missing)} if error.missing else {}),
            },
        ),
        (RuleViolationError, lambda error: {constants.ErrorField.FIELD: error.field}),
        (
            RuleViolationsError,
            lambda error: {
                constants.ErrorField.VIOLATIONS: [
                    {
                        constants.ErrorField.FIELD: violation.field,
                        constants.ErrorField.MESSAGE: violation.message,
                    }
                    for violation in error.violations
                ]
            },
        ),
        (
            BoundaryValidationError,
            lambda error: {
                constants.ErrorField.VIOLATIONS: [
                    {constants.ErrorField.FIELD: field, constants.ErrorField.MESSAGE: message}
                    for field, message in error.violations
                ]
            },
        ),
        (PostCommitError, lambda error: {constants.ErrorField.COMMITTED: error.committed}),
    )

    def to_http(self, error: CodedError) -> HTTPException:
        """Convert a ``CodedError`` to an ``HTTPException``.

        Args:
            error: Domain or system error raised by the UseCase pipeline.

        Returns:
            ``HTTPException`` with the appropriate status code and a
            structured detail body keyed by
            :class:`~loom.rest.constants.ErrorField`.  A ``401``
            also carries the ``WWW-Authenticate`` challenge required by
            RFC 9110 §11.6.1, and a :class:`~loom.core.errors.RateLimited`
            the ``Retry-After`` delay of RFC 9110 §10.2.3. A misdeclared
            status or public detail is the fixed internal error instead,
            and this method does not raise for one.
        """
        try:
            return self._convert(error)
        except _Misdeclared:
            _logger.error(
                RestEvent.HTTP_ERROR_MISDECLARED,
                extra={RestKey.ERROR_CLASS: type(error).__qualname__},
                exc_info=True,
            )
            return self.http_exception_of(
                HttpErrorResponse(
                    HTTPStatus.INTERNAL_SERVER_ERROR, error.code, INTERNAL_ERROR_MESSAGE
                )
            )

    @staticmethod
    def http_exception_of(response: HttpErrorResponse) -> HTTPException:
        """Return *response* as the ``HTTPException`` a FastAPI handler raises.

        Args:
            response: Standard error response to answer with.
        """
        return HTTPException(
            status_code=response.status,
            detail=response.detail(),
            headers=dict(response.headers) or None,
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

    def _convert(self, error: CodedError) -> HTTPException:
        status = self._status_for(error)
        message = self.public_message(status, error.message, reveal=error.public_message is True)
        detail = HttpErrorResponse(status, error.code, message).detail()
        detail.update(self._typed_fields(error))
        detail.update(self._public_detail(error, owned=detail))
        return HTTPException(
            status_code=status, detail=detail, headers=self._headers(error, status)
        )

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
    def _public_detail(error: CodedError, *, owned: Mapping[str, Any]) -> Mapping[str, Any]:
        """Return the error's ``public_detail``.

        *owned* is what the response already carries, including a
        type-specific field such as ``entity``. A public field must not
        replace one of them; keys are compared as text, so enum keys match.
        """
        try:
            extra = error.public_detail()
        except Exception as exc:
            raise _Misdeclared(f"public_detail raised {type(exc).__name__}") from None
        if not isinstance(extra, Mapping):
            raise _Misdeclared("public_detail did not return a mapping")
        overlap = set(owned) & set(extra)
        if overlap:
            names = ", ".join(sorted(overlap))
            raise _Misdeclared(f"public_detail overrides a field the mapper owns: {names}")
        return extra

    @staticmethod
    def _headers(error: CodedError, status: HTTPStatus) -> dict[str, str] | None:
        if isinstance(error, InsufficientAuthentication):
            return {WWW_AUTHENTICATE_HEADER: _step_up_challenge(error)}
        if status is HTTPStatus.UNAUTHORIZED:
            return dict(BEARER_CHALLENGE)
        if isinstance(error, RateLimited):
            return {RETRY_AFTER_HEADER: str(error.retry_after)}
        return None


class _Misdeclared(Exception):
    """An error's HTTP declaration cannot be published."""

    def __init__(self, problem: str) -> None:
        self.problem = problem
        super().__init__(problem)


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
    return f"{BEARER_CHALLENGE[WWW_AUTHENTICATE_HEADER]} {', '.join(params)}"
