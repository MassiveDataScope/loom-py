"""Provider and engine failures → the coded run-time taxonomy.

Classification is a lookup, not a chain of ``isinstance`` branches over
message text: the HTTP status decides the infrastructure sub-class, and the
exception type decides the rest. Only the ``INFRASTRUCTURE`` class is
retriable, and :attr:`~loom.ai.errors.AgentRunErrorCode.is_retriable` is the single authority on
that — this module never re-encodes the rule.

An :class:`~loom.ai.errors.AgentRunError` raised further down (a capability
refusing an ungranted operation, a tool timing out) already carries its code
and class, so it passes through unchanged instead of being reclassified.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from pydantic_ai import exceptions as pydantic_ai_exceptions
from pydantic_ai.exceptions import (
    CostCalculationFailedWarning,
    CostNotFoundWarning,
    ModelAPIError,
    ModelHTTPError,
    UnexpectedModelBehavior,
    UsageLimitExceeded,
)

from loom.ai.errors import DENIALS, AgentRunError, AgentRunErrorCode
from loom.core.errors.summary import ErrorSummary

_UNMEASURED_SPEND_WARNINGS: tuple[type[Warning], ...] = tuple(
    warning
    for warning in (
        CostNotFoundWarning,
        CostCalculationFailedWarning,
        getattr(pydantic_ai_exceptions, "UsageExtractionFailedWarning", None),
        getattr(pydantic_ai_exceptions, "UsageLimitUnavailableWarning", None),
    )
    if warning is not None
)
"""pydantic-ai's bare ``Warning`` subclasses, all of them a spend the run could
not measure. ``UsageExtractionFailedWarning`` and ``UsageLimitUnavailableWarning``
(a token or cost limit is set but a response carries no usage) first ship in
pydantic-ai releases newer than the supported floor, so each is mapped only
where it exists."""

_STATUS_CODES: Mapping[int, AgentRunErrorCode] = MappingProxyType(
    {
        401: AgentRunErrorCode.UNAUTHORIZED,
        403: AgentRunErrorCode.UNAUTHORIZED,
        408: AgentRunErrorCode.PROVIDER_UNAVAILABLE,
        429: AgentRunErrorCode.PROVIDER_RATE_LIMITED,
    }
)

_EXCEPTION_CODES: Mapping[type[Exception], AgentRunErrorCode] = MappingProxyType(
    {
        UsageLimitExceeded: AgentRunErrorCode.USAGE_LIMIT_EXCEEDED,
        UnexpectedModelBehavior: AgentRunErrorCode.OUTPUT_SCHEMA_VIOLATION,
        ModelAPIError: AgentRunErrorCode.PROVIDER_UNAVAILABLE,
        TimeoutError: AgentRunErrorCode.RUN_TIMEOUT,
        **dict.fromkeys(DENIALS, AgentRunErrorCode.UNAUTHORIZED),
        **dict.fromkeys(_UNMEASURED_SPEND_WARNINGS, AgentRunErrorCode.COST_NOT_MEASURABLE),
    }
)


def _http_code(error: ModelHTTPError) -> AgentRunErrorCode:
    """Classify a provider HTTP failure; 5xx and the unknown are outages."""
    mapped = _STATUS_CODES.get(error.status_code)
    if mapped is not None:
        return mapped
    return AgentRunErrorCode.PROVIDER_UNAVAILABLE


def classify(error: BaseException) -> AgentRunErrorCode:
    """Return the coded classification of a failed run.

    Args:
        error: Exception raised by the engine, the provider or a capability.

    Returns:
        The run-time failure code; ``PROVIDER_UNAVAILABLE`` for an
        unrecognised failure, because an unclassified outage must stay
        retriable rather than be reported as model misbehaviour.
    """
    if isinstance(error, AgentRunError):
        return error.code
    if isinstance(error, ModelHTTPError):
        return _http_code(error)
    for ancestor in type(error).__mro__:
        code = _EXCEPTION_CODES.get(ancestor)
        if code is not None:
            return code
    return AgentRunErrorCode.PROVIDER_UNAVAILABLE


def as_run_error(error: BaseException) -> AgentRunError:
    """Wrap a failure into the coded error the pillar's callers expect.

    Args:
        error: Exception raised by the engine, the provider or a capability.

    Returns:
        The original error when it is already an
        :class:`~loom.ai.errors.AgentRunError`, otherwise a new one carrying
        the classification and what loom may say of the original
        (:meth:`~loom.core.errors.summary.ErrorSummary.message_for`).
    """
    if isinstance(error, AgentRunError):
        return error
    return AgentRunError(classify(error), ErrorSummary.message_for(error))
