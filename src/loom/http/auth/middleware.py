"""Mechanism-agnostic authentication middleware.

Pure ASGI middleware — no FastAPI or Starlette dependency.  Compatible with
any ASGI-compliant framework and server.

The middleware owns the request-scoped concerns (which requests are served
without credentials, the ``401`` response, and the identity context lifecycle)
while the mechanism owns verification.  Splitting them is what lets an
application swap JWT for mutual TLS without touching a single authorization
rule.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Iterable
from http import HTTPStatus
from typing import Any, Protocol, runtime_checkable

from loom.core.errors.codes import ErrorCode
from loom.core.identity import reset_identity, set_identity
from loom.core.log_names import LogField
from loom.http.asgi import BEARER_CHALLENGE, HttpErrorResponse
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.config import JwtAuthConfig
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.event import HttpEvent

_Scope = dict[str, Any]
_Receive = Callable[[], Awaitable[dict[str, Any]]]
_Send = Callable[[dict[str, Any]], Awaitable[None]]
_ASGIApp = Callable[[_Scope, _Receive, _Send], Awaitable[None]]

_HTTP_SCOPE = "http"
_UNAUTHORIZED = HttpErrorResponse(
    HTTPStatus.UNAUTHORIZED,
    ErrorCode.UNAUTHENTICATED,
    "Authentication required: missing or invalid credentials.",
    tuple(BEARER_CHALLENGE.items()),
)
_UNAVAILABLE = HttpErrorResponse(
    HTTPStatus.SERVICE_UNAVAILABLE,
    ErrorCode.SERVICE_UNAVAILABLE,
    "Authentication is temporarily unavailable.",
)

_logger = logging.getLogger(__name__)


@runtime_checkable
class AnonymousRequests(Protocol):
    """Which requests an application serves without credentials.

    Asked before authentication on every HTTP request, so an answer costs
    no more than a set lookup and the few patterns a public route declares.
    """

    def admits(self, method: str, path: str) -> bool:
        """Whether the request *method* *path* is served without credentials."""
        ...


class AuthenticationMiddleware:
    """Authenticates every HTTP request through a pluggable mechanism.

    On each HTTP request it does not serve without credentials:

    1. Builds :class:`~loom.http.auth.abc.RequestCredentials` from the ASGI
       scope.
    2. Asks the :class:`~loom.http.auth.abc.Authenticator` for an identity.
    3. On refusal, answers ``401`` with the framework's standard error body
       and a ``WWW-Authenticate`` challenge.  The message is deliberately
       generic for every failure mode (no oracle), and the refusal is logged at
       ``INFO`` — the response and the log have different audiences, and only the
       response has an attacker in it.  Never the credential: a log holding a
       bearer token turns log access into API access.
    4. On success, installs the identity for the duration of the request,
       starting its delegation (work the request causes, tasks that outlive
       it included, acts as its caller for ``identity.max_delegation_seconds``),
       and restores the previous one in a ``finally`` — without it, a reused
       worker task would inherit the previous caller.
    5. When the authenticator raises
       :class:`~loom.http.auth.errors.AuthenticationUnavailable`, answers ``503``
       with the standard error body and a fixed message, and logs the cause at
       ``WARNING``.  Any other exception propagates unchanged.

    A request served without credentials is never authenticated, even when it
    carries a token: it runs as the anonymous caller.

    Non-HTTP scopes (WebSocket, lifespan) are passed through unchanged.

    Args:
        app: The ASGI application to wrap.
        authenticator: Mechanism that verifies callers.
        exclude_paths: The requests served without authentication: exact
            paths, for every method, or an :class:`AnonymousRequests` that
            decides by method and path.

    Example::

        app.add_middleware(
            AuthenticationMiddleware,
            authenticator=MyApiKeyAuthenticator(store),
            exclude_paths=("/health",),
        )
    """

    def __init__(
        self,
        app: _ASGIApp,
        *,
        authenticator: Authenticator,
        exclude_paths: Iterable[str] | AnonymousRequests = (),
    ) -> None:
        self._app = app
        self._authenticator = authenticator
        self._admits: Callable[[str, str], bool]
        if isinstance(exclude_paths, AnonymousRequests):
            self._admits = exclude_paths.admits
        else:
            paths = frozenset(exclude_paths)
            self._admits = lambda _method, path: path in paths

    async def __call__(self, scope: _Scope, receive: _Receive, send: _Send) -> None:
        """Authenticate the request, then delegate to the wrapped application."""
        if scope["type"] != _HTTP_SCOPE or self._admits(scope["method"], scope["path"]):
            await self._app(scope, receive, send)
            return

        try:
            identity = await self._authenticator.authenticate(_credentials(scope))
        except AuthenticationUnavailable:
            _logger.warning(
                HttpEvent.AUTHENTICATION_UNAVAILABLE,
                extra={LogField.HTTP_REQUEST_METHOD: scope.get("method")},
                exc_info=True,
            )
            await _UNAVAILABLE.send(send)
            return

        if identity is None:
            _logger.info(
                HttpEvent.AUTHENTICATION_REFUSED,
                extra={LogField.HTTP_REQUEST_METHOD: scope.get("method")},
            )
            await _UNAUTHORIZED.send(send)
            return

        token = set_identity(identity)
        try:
            await self._app(scope, receive, send)
        finally:
            reset_identity(token)


class JwtAuthMiddleware:
    """Stateless JWT bearer authentication, as a ready-made middleware.

    Thin composition over :class:`AuthenticationMiddleware` and
    :class:`~loom.http.auth.jwt.JwtAuthenticator`: it exists so applications
    that only need JWT wire one class instead of two. A standalone helper for
    hand-built applications: loom compositions do not mount it, and
    ``AuthExclusions.verify`` does not see the exclusions it holds.

    Args:
        app: The ASGI application to wrap.
        config: Validated :class:`~loom.http.auth.config.JwtAuthConfig`.

    Raises:
        ImportError: If the optional ``pyjwt`` dependency is not installed.

    Example — FastAPI::

        from loom.http.auth.config import JwtAuthConfig
        from loom.http.auth.middleware import JwtAuthMiddleware

        config = JwtAuthConfig(secret_path="/run/secrets/jwt", algorithms=(JwtAlgorithm.HS256,))
        app.add_middleware(JwtAuthMiddleware, config=config)
    """

    def __init__(self, app: _ASGIApp, *, config: JwtAuthConfig) -> None:
        self._delegate = AuthenticationMiddleware(
            app,
            authenticator=JwtAuthenticator(config),
            exclude_paths=config.exclude_paths,
        )

    async def __call__(self, scope: _Scope, receive: _Receive, send: _Send) -> None:
        """Delegate to the generic authentication middleware."""
        await self._delegate(scope, receive, send)


def _credentials(scope: _Scope) -> RequestCredentials:
    """Adapt an ASGI scope to the transport-free credentials contract."""
    headers: list[tuple[bytes, bytes]] = scope.get("headers", [])
    client = scope.get("client")
    return RequestCredentials(
        headers={key.decode("latin-1"): value.decode("latin-1") for key, value in headers},
        path=scope.get("path", ""),
        client_host=client[0] if client else None,
    )
