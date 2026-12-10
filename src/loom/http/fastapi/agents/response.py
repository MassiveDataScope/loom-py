"""Single-pass JSON response for the agent endpoints.

:class:`~loom.http.fastapi.response.MsgspecJSONResponse` raises on any type
``msgspec`` cannot encode natively, and an agent's answer is decoded from the
model's output into whatever shape the artifact declared — including backend
types that arrive through a capability. A bodyless 500 at the last moment of a
paid run is the failure mode :mod:`loom.http.json` removes; this module
encodes with its encoder.
"""

from __future__ import annotations

from collections.abc import Mapping, MutableMapping
from typing import Any

from starlette.responses import Response

from loom.ai.abc import AgentResult, FinalEvent
from loom.ai.transport import TransportError
from loom.core.errors import CodedError
from loom.core.identity import Identity
from loom.http.auth.middleware import RequestCaller
from loom.http.errors import HttpErrorMapper
from loom.http.fastapi.response import MsgspecJSONResponse
from loom.http.json import ENCODER

_error_mapper = HttpErrorMapper()


async def require_caller(
    scope: MutableMapping[str, Any], route: str, *, is_anonymous_allowed: bool
) -> Identity:
    """Return the caller of an agent request, refusing an unverified one before existence.

    An agent that does not allow anonymous callers asks the lock every
    private route asks
    (:meth:`~loom.http.auth.middleware.RequestCaller.identity_for`); an
    unknown agent never allows them, so an anonymous probe is refused
    whatever the name, which stops the surface from serving as an agent
    directory. An agent that allows them never refuses: it runs as the
    verified caller when the request presents valid credentials, else as
    ``ANONYMOUS`` (:meth:`~loom.http.auth.middleware.RequestCaller.optional_identity`).

    Args:
        scope: The ASGI scope of the request.
        route: The template of the route the request reached.
        is_anonymous_allowed: Whether the agent addressed serves anonymous callers
            (:meth:`~loom.ai.config.AiConfig.is_anonymous_allowed`).

    Raises:
        TransportError: The lock's ``401`` with its challenge, or its ``503``.

    Example::

        identity = await require_caller(request.scope, path, is_anonymous_allowed=False)
    """
    caller = RequestCaller.from_scope(scope)
    if is_anonymous_allowed:
        return await caller.optional_identity()
    try:
        return await caller.identity_for(route, is_public=False)
    except CodedError as refusal:
        response = _error_mapper.response_for(refusal)
        raise TransportError(
            response.status, response.code, response.message, response.headers
        ) from refusal


def result_payload(result: AgentResult | FinalEvent) -> Mapping[str, object]:
    """Project a completed run onto the published ``/run`` body or ``final`` frame.

    Both surfaces publish the same four keys, always present (``null`` when
    absent: a fixed shape). The result is projected rather than encoded
    wholesale so a field added to :class:`~loom.ai.abc.AgentResult` or
    :class:`~loom.ai.abc.FinalEvent` for in-process use — the run's new
    ``messages``, the provider's own ``provider_details`` of the answer — can
    never reach the wire by accident.

    Args:
        result: The completed run, or its terminal stream event.

    Returns:
        ``{"output", "usage", "interaction_id", "hook_result"}``.
    """
    return {
        "output": result.output,
        "usage": result.usage,
        "interaction_id": result.interaction_id,
        "hook_result": result.hook_result,
    }


class AgentJSONResponse(MsgspecJSONResponse):
    """Agent response encoded once by the shared :data:`loom.http.json.ENCODER`.

    Example::

        return AgentJSONResponse(content=result_payload(result))
    """

    def render(self, content: object) -> bytes:
        """Encode *content* to JSON bytes in a single pass.

        Args:
            content: Value to serialise, typically the mapping
                :func:`result_payload` or :func:`error_response` built.

        Returns:
            The UTF-8 encoded JSON body.
        """
        return ENCODER.encode(content)


def error_response(
    status_code: int,
    code: str,
    message: str,
    *,
    interaction_id: str | None = None,
    headers: tuple[tuple[str, str], ...] = (),
) -> Response:
    """Build the flat ``{"code", "message", "interaction_id"}`` body agent surfaces refuse with.

    Both the HTTP surface and the A2A one answer a pre-first-byte failure with
    the same fields, so the shape is defined once here rather than once per
    transport. ``interaction_id`` is always on the wire — ``null`` when the
    failure happened before a run was admitted — because a fixed shape beats a
    conditional one.

    Args:
        status_code: HTTP status of the response.
        code: Stable machine-readable code.
        message: Human-readable description, safe to return to the caller.
        interaction_id: Identifier of the admitted run the failure belongs to,
            the only handle correlating it with the server-side log line.
        headers: Headers to answer with, such as an authentication challenge.

    Returns:
        The encoded error response.

    Example::

        return error_response(404, "AGENT_NOT_FOUND", "no agent named 'x' is exposed")
    """
    return AgentJSONResponse(
        content={"code": code, "message": message, "interaction_id": interaction_id},
        status_code=status_code,
        headers=dict(headers) or None,
    )
