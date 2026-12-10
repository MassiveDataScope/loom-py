"""Mechanism-agnostic authentication middleware and the caller it leaves on each request.

Pure ASGI middleware — no FastAPI or Starlette dependency.  Compatible with
any ASGI-compliant framework and server.

The middleware decides nothing: it leaves a :class:`RequestCaller` on every
HTTP request, and the route the router chose decides whether it needs that
caller.  A private route verifies it before it reads the body or runs its use
case; a public route never does.  Nothing compares a path outside the router,
so the router and the decision cannot disagree.  The mechanism owns
verification, which is what lets an application swap JWT for mutual TLS
without touching a single authorization rule.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping, MutableMapping
from typing import Any

from loom.core.errors import Unauthenticated
from loom.core.identity import ANONYMOUS, Identity, current_identity
from loom.core.log_names import LogField
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.config import JwtAuthConfig
from loom.http.auth.errors import AuthenticationUnavailable, InvalidCredentials
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.event import HttpEvent

_Scope = dict[str, Any]
_Receive = Callable[[], Awaitable[dict[str, Any]]]
_Send = Callable[[dict[str, Any]], Awaitable[None]]
_ASGIApp = Callable[[_Scope, _Receive, _Send], Awaitable[None]]

_HTTP_SCOPE = "http"
_CALLER_SCOPE_KEY = "loom.caller"
_REFUSAL_MESSAGE = "Authentication required: missing or invalid credentials."

_logger = logging.getLogger(__name__)


class RequestCaller:
    """The caller of one HTTP request, verified the first time something asks.

    :class:`AuthenticationMiddleware` leaves one on every HTTP request.
    Asking is async, since a mechanism may fetch keys, and the answer is
    kept for the request, a failure included: the authenticator is asked at
    most once per request however many readers ask.

    Without a mechanism (no authentication middleware on the request) the
    caller is the identity acting, which is whatever the transport installed.

    Args:
        authenticator: Mechanism that verifies the request's credentials;
            ``None`` reads the identity acting instead.
        scope: The ASGI scope of the request.
    """

    __slots__ = ("_authenticator", "_client", "_headers", "_method", "_outcome", "_path")

    def __init__(self, authenticator: Authenticator | None, scope: Mapping[str, Any]) -> None:
        self._authenticator = authenticator
        self._headers: list[tuple[bytes, bytes]] = scope.get("headers", [])
        self._path: str = scope.get("path", "")
        self._client = scope.get("client")
        self._method = scope.get("method")
        self._outcome: Identity | AuthenticationUnavailable | None = None

    @classmethod
    def of(cls, scope: MutableMapping[str, Any]) -> RequestCaller:
        """Return the caller the middleware left on *scope*, or one reading the identity acting."""
        caller: RequestCaller | None = scope.get(_CALLER_SCOPE_KEY)
        return caller if caller is not None else cls(None, scope)

    async def identity(self) -> Identity:
        """Return the verified caller, or ``ANONYMOUS`` when the credentials verify no one.

        The one accessor of the request's caller: a middleware mounted after
        authentication reads it with ``await``.

        Raises:
            AuthenticationUnavailable: When the mechanism cannot decide right
                now; raised again to every later reader of the same request.
        """
        if self._outcome is None:
            self._outcome = await self._verified()
        if isinstance(self._outcome, AuthenticationUnavailable):
            raise self._outcome
        return self._outcome

    async def identity_for(self, route: str, *, is_public: bool) -> Identity:
        """Return the identity the handler of *route* runs as: the lock of every private route.

        A public route never verifies: a token sent to it is ignored and its
        handler runs as the identity acting. A private route refuses a
        request that verifies no one, logging the refusal at ``INFO`` with
        the route template and the method, never the credential; the
        message is the same for every failure, so the answer is no oracle.

        Args:
            route: The template of the route, never the raw path.
            is_public: Whether the route serves callers without credentials.

        Raises:
            Unauthenticated: On a private route, for a request that presented
                no bearer token (``401`` with a plain ``Bearer`` challenge).
            InvalidCredentials: On a private route, for a bearer token the
                mechanism refused (``401`` with ``error="invalid_token"``).
            AuthenticationUnavailable: On a private route, when the mechanism
                cannot decide right now (``503``).
        """
        if is_public:
            return current_identity()
        identity = await self.identity()
        if identity.is_authenticated:
            return identity
        _logger.info(
            HttpEvent.AUTHENTICATION_REFUSED,
            extra={LogField.HTTP_REQUEST_METHOD: self._method, LogField.HTTP_ROUTE: route},
        )
        if self._credentials().bearer_token is None:
            raise Unauthenticated(_REFUSAL_MESSAGE)
        raise InvalidCredentials(_REFUSAL_MESSAGE)

    async def _verified(self) -> Identity | AuthenticationUnavailable:
        """Ask the mechanism once; an outage is logged at ``WARNING`` and kept as the answer."""
        if self._authenticator is None:
            return current_identity()
        try:
            identity = await self._authenticator.authenticate(self._credentials())
        except AuthenticationUnavailable as unavailable:
            _logger.warning(
                HttpEvent.AUTHENTICATION_UNAVAILABLE,
                extra={LogField.HTTP_REQUEST_METHOD: self._method},
                exc_info=True,
            )
            return unavailable
        return ANONYMOUS if identity is None else identity

    def _credentials(self) -> RequestCredentials:
        """Adapt the request's headers, path and peer to the transport-free credentials."""
        client = self._client
        return RequestCredentials(
            headers={
                key.decode("latin-1"): value.decode("latin-1") for key, value in self._headers
            },
            path=self._path,
            client_host=client[0] if client else None,
        )


class AuthenticationMiddleware:
    """Leaves a :class:`RequestCaller` on every HTTP request; never verifies, never refuses.

    Verification happens when a route asks
    (:meth:`RequestCaller.identity_for`): a private route verifies before it
    reads the body, a public one never does. Routes added by hand to an
    application are not guarded by loom; one that needs a caller asks the
    same lock as the first line of its handler::

        identity = await RequestCaller.of(request.scope).identity_for(
            "/reports/{report_id}", is_public=False
        )

    Non-HTTP scopes (WebSocket, lifespan) are passed through unchanged.

    Args:
        app: The ASGI application to wrap.
        authenticator: Mechanism that verifies callers.

    Example::

        app.add_middleware(AuthenticationMiddleware, authenticator=MyApiKeyAuthenticator(store))
    """

    def __init__(self, app: _ASGIApp, *, authenticator: Authenticator) -> None:
        self._app = app
        self._authenticator = authenticator

    async def __call__(self, scope: _Scope, receive: _Receive, send: _Send) -> None:
        """Leave the request's caller on *scope*, then delegate to the wrapped application."""
        if scope["type"] == _HTTP_SCOPE:
            scope[_CALLER_SCOPE_KEY] = RequestCaller(self._authenticator, scope)
        await self._app(scope, receive, send)


class JwtAuthMiddleware:
    """Stateless JWT bearer authentication, as a ready-made middleware.

    Thin composition over :class:`AuthenticationMiddleware` and
    :class:`~loom.http.auth.jwt.JwtAuthenticator`: it exists so applications
    that only need JWT wire one class instead of two. A standalone helper for
    hand-built applications: loom compositions do not mount it.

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
        self._delegate = AuthenticationMiddleware(app, authenticator=JwtAuthenticator(config))

    async def __call__(self, scope: _Scope, receive: _Receive, send: _Send) -> None:
        """Delegate to the generic authentication middleware."""
        await self._delegate(scope, receive, send)
