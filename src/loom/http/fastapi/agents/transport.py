"""Transport rules shared by the HTTP and the A2A agent surfaces.

Both surfaces put the same run behind two different wire protocols, so both
need the same request-path rules: the failure that is still a status code, and
the heartbeat race that keeps a silent stream alive without letting a timeout
tear down the run it is protecting.

This module owns those rules once. It is deliberately protocol-agnostic:
:func:`with_heartbeats` relays already-encoded ``bytes``, so the HTTP surface
can feed it SSE event frames and the A2A surface JSON-RPC envelopes, and
neither has to reimplement the race. Everything above the frame — which frames
exist, what they are named, how many an agent event projects to — stays with
the transport that defines it.

The caller rule is here too: :func:`require_caller` is the one lock both
surfaces ask before they look the agent up.

Nothing here renders a response: the two surfaces encode their own bodies. The
body cap is :class:`~loom.http.asgi.RequestBodyLimit`, which each surface reads
through and answers as :meth:`TransportError.prompt_too_large`.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, MutableMapping
from typing import Any, Final

from loom.core.identity import Identity
from loom.http.asgi import HttpErrorResponse
from loom.http.auth.middleware import RequestCaller

BODY_OVERHEAD_BYTES: Final[int] = 64 * 1024
"""Headroom over the declared field caps for the JSON envelope around them.

The agent surface's body cap is ``max_prompt_bytes + max_state_bytes +
BODY_OVERHEAD_BYTES``; anything larger is refused before buffering
beyond the cap. Every other surface using this constant has no ``state``
field, so its own cap stays ``max_prompt_bytes + BODY_OVERHEAD_BYTES``.
"""

HEARTBEAT_MS: Final[int] = 15_000
"""Silence after which a streaming surface emits one comment frame.

Well under the 30 s idle timeout of the common reverse proxies, and not
configurable: it is a property of the transport, not of an agent.
"""

HEARTBEAT_FRAME: Final[bytes] = b": ping\n\n"
"""SSE comment frame keeping a silent stream alive; clients ignore it."""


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


async def _next_frame(frames: AsyncIterator[bytes]) -> bytes | None:
    """Await the next frame, reporting exhaustion as ``None``."""
    try:
        return await anext(frames)
    except StopAsyncIteration:
        return None


async def _drain(pending: asyncio.Future[bytes | None] | None) -> None:
    """Cancel the awaited frame and wait for it, so nothing outlives the stream.

    The wait is shielded and repeated until the frame task is done. A server
    that cancels its handler again at every checkpoint (an ``anyio`` cancel
    scope does, after a disconnect) would otherwise cancel the frame task a
    second time through the bare await — cutting the output hook it shields —
    and then return early, letting the caller close a generator that task is
    still running.
    """
    if pending is None:
        return
    pending.cancel()
    while not pending.done():
        try:
            await asyncio.shield(pending)
        except (Exception, asyncio.CancelledError):
            continue


async def with_heartbeats(
    frames: AsyncIterator[bytes], *, heartbeat_ms: int
) -> AsyncIterator[bytes]:
    """Relay encoded frames, emitting a comment frame during long silences.

    Every silence longer than *heartbeat_ms* produces one
    :data:`HEARTBEAT_FRAME` and the race starts again. The awaited frame is
    shielded from the heartbeat — a timeout must not tear down the run it is
    keeping alive — and is cancelled and drained when the consumer goes away,
    so no work outlives it.

    The race lives in this generator rather than in a background task feeding a
    queue: a background task survives the disconnect cancellation and keeps a
    run burning tokens with nobody listening.

    Args:
        frames: Already-encoded frames to relay, in order; exhaustion ends the
            stream.
        heartbeat_ms: Silence after which a comment frame is emitted.

    Yields:
        The relayed frames, interleaved with heartbeat comment frames.

    Example::

        async for frame in with_heartbeats(encoded, heartbeat_ms=HEARTBEAT_MS):
            ...
    """
    iterator = frames.__aiter__()
    beat = heartbeat_ms / 1000
    pending: asyncio.Future[bytes | None] | None = None
    try:
        while True:
            if pending is None:
                pending = asyncio.ensure_future(_next_frame(iterator))
            try:
                async with asyncio.timeout(beat):
                    frame = await asyncio.shield(pending)
            except TimeoutError:
                yield HEARTBEAT_FRAME
                continue
            pending = None
            if frame is None:
                return
            yield frame
    finally:
        await _drain(pending)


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
    return await caller.identity_for(route, is_public=False)
