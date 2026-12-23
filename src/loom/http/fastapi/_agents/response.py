"""Single-pass JSON response for the agent endpoints.

:class:`~loom.http.fastapi._response.MsgspecJSONResponse` raises on any type
``msgspec`` cannot encode natively, and an agent's answer is decoded from the
model's output into whatever shape the artifact declared — including backend
types that arrive through a capability. A bodyless 500 at the last moment of a
paid run is the failure mode :mod:`loom.http._json` removes; this module
encodes with its encoder.
"""

from __future__ import annotations

from starlette.responses import Response

from loom.http._json import ENCODER
from loom.http.fastapi._response import MsgspecJSONResponse


class AgentJSONResponse(MsgspecJSONResponse):
    """Agent response encoded once by the shared :data:`loom.http._json.ENCODER`.

    Example::

        return AgentJSONResponse(content=result.wire_payload)
    """

    def render(self, content: object) -> bytes:
        """Encode *content* to JSON bytes in a single pass.

        Args:
            content: Value to serialise, typically the mapping
                :attr:`~loom.ai.abc.CompletedRun.wire_payload` or
                :func:`error_response` built.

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

    Returns:
        The encoded error response.

    Example::

        return error_response(404, "AGENT_NOT_FOUND", "no agent named 'x' is exposed")
    """
    return AgentJSONResponse(
        content={"code": code, "message": message, "interaction_id": interaction_id},
        status_code=status_code,
    )
