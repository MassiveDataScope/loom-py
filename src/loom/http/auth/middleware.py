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
from collections.abc import Awaitable, Callable, Generator, MutableMapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from http import HTTPStatus
from typing import Any

from loom.core.errors import InvalidValue, Unauthenticated
from loom.core.identity import ANONYMOUS, Identity, IdentityContext
from loom.core.log_names import LogField
from loom.http._asgi import DEFAULT_WWW_AUTHENTICATE, WWW_AUTHENTICATE_HEADER
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.errors import AuthenticationUnavailable, InvalidCredentials, is_challenge
from loom.http.event import HttpEvent

__all__ = ["RequestCaller"]

_Scope = MutableMapping[str, Any]
_Message = MutableMapping[str, Any]
_Receive = Callable[[], Awaitable[_Message]]
_Send = Callable[[_Message], Awaitable[None]]
_ASGIApp = Callable[[_Scope, _Receive, _Send], Awaitable[None]]

_HTTP_SCOPE = "http"
_CALLER_SCOPE_KEY = "loom.caller"
VERIFIED_CLAIMS_SCOPE_KEY = "loom.verified_claims"
"""Scope key under which a transport leaves the claims its platform verified."""

_CHALLENGE_HEADER = WWW_AUTHENTICATE_HEADER.lower().encode("ascii")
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
        www_authenticate: The mounted mechanism's validated challenge.
    """

    __slots__ = ("_authenticator", "_credentials", "_outcome", "_scope", "_www_authenticate")

    def __init__(
        self,
        authenticator: Authenticator | None,
        scope: _Scope,
        www_authenticate: str = DEFAULT_WWW_AUTHENTICATE,
    ) -> None:
        self._authenticator = authenticator
        self._scope = scope
        self._www_authenticate = www_authenticate
        self._credentials: RequestCredentials | None = None
        self._outcome: Identity | InvalidCredentials | AuthenticationUnavailable | None = None

    @classmethod
    def from_scope(cls, scope: _Scope) -> RequestCaller:
        """Return the caller the middleware left on *scope*, or one reading the identity acting."""
        caller: RequestCaller | None = scope.get(_CALLER_SCOPE_KEY)
        return caller if caller is not None else cls(None, scope)

    def add_challenge(self, status: int, headers: list[tuple[bytes, bytes]]) -> None:
        """Fill a missing challenge in the raw ASGI headers, before generated headers."""
        if status == HTTPStatus.UNAUTHORIZED and all(
            name.lower() != _CHALLENGE_HEADER for name, _ in headers
        ):
            headers.insert(0, (_CHALLENGE_HEADER, self._www_authenticate.encode("ascii")))

    @classmethod
    def locked_app(cls, app: _ASGIApp, route: str) -> _ASGIApp:
        """Wrap the ASGI *app* of the private route *route* in its lock.

        The lock answers before the route resolves its path parameters,
        query or body; the handler then reads the kept identity.
        """

        async def lock(scope: _Scope, receive: _Receive, send: _Send) -> None:
            await cls.from_scope(scope).identity_for(route, is_locked=True)
            await app(scope, receive, send)

        return lock

    async def identity(self) -> Identity:
        """Return the verified caller, or ``ANONYMOUS`` when the credentials verify no one.

        The one accessor of the request's caller for a middleware: it reads it
        with ``await``, verifying on demand, and is never refused.

        Raises:
            AuthenticationUnavailable: When the mechanism cannot decide right
                now; raised again to every later reader of the same request.
        """
        outcome = await self._answer()
        if isinstance(outcome, AuthenticationUnavailable):
            raise outcome
        return ANONYMOUS if isinstance(outcome, InvalidCredentials) else outcome

    async def identity_for(self, route: str, *, is_locked: bool) -> Identity:
        """Return the identity the handler of *route* runs as: the lock of every private route.

        A public route never verifies: a token sent to it is ignored and its
        handler runs as the identity acting. A private route refuses a
        request that verifies no one, logging the refusal at ``INFO`` with
        the route template and the method, never the credential; the
        message is the same for every failure, so the answer is no oracle.

        Args:
            route: The template of the route, never the raw path.
            is_locked: Whether the route refuses a caller the mechanism does not verify.

        Raises:
            Unauthenticated: On a private route, for a request that presented
                nothing the mechanism reads (``401`` with the mechanism's challenge).
            InvalidCredentials: On a private route, for a credential the
                mechanism refused (``401`` with its refusal challenge, when supplied).
            AuthenticationUnavailable: On a private route, when the mechanism
                cannot decide right now (``503``).
        """
        if not is_locked:
            return IdentityContext.current().effective
        identity = await self.optional_identity(route)
        if identity.is_authenticated:
            return identity
        self._log_refusal(route)
        raise Unauthenticated(_REFUSAL_MESSAGE)

    async def optional_identity(self, route: str) -> Identity:
        """Return the caller of *route*, open to anyone: ``ANONYMOUS`` when nothing is presented.

        The mechanism is always asked, so an API key or a client certificate
        verifies like a bearer token. A presented credential it refuses is
        refused here too, as on a private route: a client that sent one wants
        to know it failed.

        Args:
            route: The template of the route, never the raw path.

        Raises:
            InvalidCredentials: For a credential the mechanism refused (``401``).
            AuthenticationUnavailable: When the mechanism cannot decide right
                now (``503``).
        """
        outcome = await self._answer()
        if isinstance(outcome, AuthenticationUnavailable):
            raise outcome
        if isinstance(outcome, InvalidCredentials):
            self._log_refusal(route)
            raise InvalidCredentials(
                _REFUSAL_MESSAGE, www_authenticate=outcome.www_authenticate
            ) from outcome
        return outcome

    async def _answer(self) -> Identity | InvalidCredentials | AuthenticationUnavailable:
        """The mechanism's answer for this request, asked once and kept, a failure included."""
        if self._outcome is None:
            self._outcome = await self._verified()
        return self._outcome

    async def _verified(self) -> Identity | InvalidCredentials | AuthenticationUnavailable:
        """Ask the mechanism; an outage is logged at ``WARNING`` and kept as the answer."""
        if self._authenticator is None:
            return IdentityContext.current().effective
        try:
            identity = await self._authenticator.authenticate(self._request_credentials())
        except InvalidCredentials as refused:
            return refused
        except AuthenticationUnavailable as unavailable:
            _logger.warning(
                HttpEvent.AUTHENTICATION_UNAVAILABLE,
                extra={LogField.HTTP_REQUEST_METHOD: self._scope.get("method")},
                exc_info=True,
            )
            return unavailable
        return ANONYMOUS if identity is None else identity

    def _log_refusal(self, route: str) -> None:
        """Log one refusal at ``INFO``: method and route template, never the credential."""
        _logger.info(
            HttpEvent.AUTHENTICATION_REFUSED,
            extra={
                LogField.HTTP_REQUEST_METHOD: self._scope.get("method"),
                LogField.HTTP_ROUTE: route,
            },
        )

    def _request_credentials(self) -> RequestCredentials:
        """Adapt what the scope says of the caller once to the transport-free credentials."""
        if self._credentials is None:
            client = self._scope.get("client")
            self._credentials = RequestCredentials(
                headers={
                    key.decode("latin-1"): value.decode("latin-1")
                    for key, value in self._scope.get("headers", [])
                },
                path=self._scope.get("path", ""),
                client_host=client[0] if client else None,
                verified_claims=self._scope.get(VERIFIED_CLAIMS_SCOPE_KEY),
            )
        return self._credentials


@dataclass(frozen=True)
class _StatedCaller:
    """Answers *identity* as *mechanism* would have verified it, reading no credential.

    It takes the mechanism's name, and keeps its roles only when the mechanism
    provides them.
    """

    mechanism: Authenticator
    identity: Identity

    @property
    def name(self) -> str:
        return self.mechanism.name

    @property
    def provides_roles(self) -> bool:
        return self.mechanism.provides_roles

    @property
    def www_authenticate(self) -> str:
        return self.mechanism.www_authenticate

    async def authenticate(self, credentials: RequestCredentials) -> Identity:
        del credentials
        roles = self.identity.roles if self.provides_roles else ()
        return replace(self.identity, roles=roles, mechanism=self.name)


_stated_identity: ContextVar[Identity | None] = ContextVar("loom_stated_identity", default=None)


class AuthenticationMiddleware:
    """Leaves a :class:`RequestCaller` on every HTTP request; never verifies, never refuses.

    It protects nothing by itself: each private route locks itself
    (:meth:`RequestCaller.identity_for`), verifying before it reads its
    path parameters or body, and a public route never verifies. Routes
    added by hand to an application are not locked by loom; one that needs
    a caller asks the same lock as the first line of its handler::

        identity = await RequestCaller.from_scope(request.scope).identity_for(
            "/reports/{report_id}", is_locked=True
        )

    Non-HTTP scopes (WebSocket, lifespan) are passed through unchanged.

    Args:
        app: The ASGI application to wrap.
        authenticator: Mechanism that verifies callers.
        www_authenticate: The captured challenge. When omitted, read it once
            from *authenticator* during construction.

    Raises:
        InvalidValue: When the challenge is missing or invalid.

    Example::

        app.add_middleware(AuthenticationMiddleware, authenticator=MyApiKeyAuthenticator(store))
    """

    def __init__(
        self,
        app: _ASGIApp,
        *,
        authenticator: Authenticator,
        www_authenticate: str | None = None,
    ) -> None:
        self._app = app
        self._authenticator = authenticator
        self._www_authenticate = self.checked_challenge(
            getattr(authenticator, "www_authenticate", None)
            if www_authenticate is None
            else www_authenticate
        )

    @staticmethod
    def checked_challenge(value: object) -> str:
        """Return *value* when it is one RFC 9110 challenge.

        Raises:
            InvalidValue: When *value* is outside the challenge grammar.
        """
        if not is_challenge(value):
            raise InvalidValue("Authenticator.www_authenticate must be one RFC 9110 challenge")
        return value

    @staticmethod
    @contextmanager
    def stating(identity: Identity) -> Generator[None]:
        """Serve the one request sent in this block as *identity*, asking no mechanism.

        For the test clients of :mod:`loom.testing`, never for application
        code. The request takes the identity, so nothing it starts inherits it.
        """
        token = _stated_identity.set(identity)
        try:
            yield
        finally:
            _stated_identity.reset(token)

    async def __call__(self, scope: _Scope, receive: _Receive, send: _Send) -> None:
        """Leave the request's caller on *scope*, then delegate to the wrapped application."""
        if scope["type"] == _HTTP_SCOPE:
            scope[_CALLER_SCOPE_KEY] = RequestCaller(
                self._request_authenticator(), scope, self._www_authenticate
            )
        await self._app(scope, receive, send)

    def _request_authenticator(self) -> Authenticator:
        """The mechanism, or the caller a test stated for this request, taken only once."""
        identity = _stated_identity.get()
        if identity is None:
            return self._authenticator
        _stated_identity.set(None)
        return _StatedCaller(self._authenticator, identity)
