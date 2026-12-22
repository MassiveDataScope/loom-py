"""Transport rules shared by the HTTP and the A2A agent surfaces.

Both surfaces put the same run behind two different wire protocols, so both
need the same request-path rules: the failure that is still a status code and
the body headroom. The stream itself is
:class:`~loom.http.fastapi._sse.EventStreamResponse`; which frames exist and
what they are named stays with the surface that defines them.

The caller rule is here too: :func:`require_caller` is the one lock both
surfaces ask before they look the agent up.

Nothing here renders a response: the two surfaces encode their own bodies. The
body cap is :class:`~loom.http._asgi.RequestBodyLimit`, which each surface reads
through and answers as :meth:`TransportError.prompt_too_large`.
"""

from __future__ import annotations

from collections.abc import MutableMapping
from typing import Any, Final

from loom.core.identity import Identity
from loom.http._asgi import HttpErrorResponse
from loom.http.auth.middleware import RequestCaller

BODY_OVERHEAD_BYTES: Final[int] = 64 * 1024
"""Headroom over the declared field caps for the JSON envelope around them.

The agent surface's body cap is ``max_prompt_bytes + max_state_bytes +
BODY_OVERHEAD_BYTES``; anything larger is refused before buffering
beyond the cap. Every other surface using this constant has no ``state``
field, so its own cap stays ``max_prompt_bytes + BODY_OVERHEAD_BYTES``.
"""


class TransportError(Exception):
    """A failure that is still a status code because no byte was sent yet.

    Rendering is left to the caller: this module stays free of any response
    type, so it never has to import a transport's encoder and the import graph
    keeps pointing one way — from a surface into the shared rules, never back.

    Args:
        status_code: HTTP status to answer with.
        code: Stable machine-readable code carried in the body.
        message: Human-readable description, safe to return to the caller.

    Attributes:
        status_code: HTTP status to answer with.
        code: Stable machine-readable code carried in the body.
        message: Human-readable description, safe to return to the caller.
    """

    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message

    @classmethod
    def prompt_too_large(cls, max_bytes: int) -> TransportError:
        """Return the ``413 PROMPT_TOO_LARGE`` of a body or prompt over *max_bytes*.

        The message is the framework's standard ``413`` text.
        """
        return cls(413, "PROMPT_TOO_LARGE", HttpErrorResponse.payload_too_large(max_bytes).message)


async def require_caller(
    scope: MutableMapping[str, Any], route: str, *, is_anonymous_allowed: bool
) -> Identity:
    """Return the caller of an agent request, refusing an unverified one before existence.

    An agent that does not allow anonymous callers asks the lock every
    private route asks
    (:meth:`~loom.http.auth.middleware.RequestCaller.identity_for`); an
    unknown agent never allows them, so an anonymous probe is refused
    whatever the name, which stops the surface from serving as an agent
    directory. An agent that allows them asks the mechanism too and runs as
    ``ANONYMOUS`` only when nothing is presented
    (:meth:`~loom.http.auth.middleware.RequestCaller.optional_identity`).
    A refusal propagates to the application's error handlers, so every
    surface answers it with the same body.

    Args:
        scope: The ASGI scope of the request.
        route: The template of the route the request reached.
        is_anonymous_allowed: Whether the agent addressed serves anonymous callers
            (:meth:`~loom.ai.config.AiConfig.is_anonymous_allowed`).

    Raises:
        Unauthenticated: The lock's ``401`` with its challenge
            (:class:`~loom.http.auth.errors.InvalidCredentials` included).
        AuthenticationUnavailable: The lock's ``503``.

    Example::

        identity = await require_caller(request.scope, path, is_anonymous_allowed=False)
    """
    caller = RequestCaller.from_scope(scope)
    if is_anonymous_allowed:
        return await caller.optional_identity(route)
    return await caller.identity_for(route, is_locked=True)
