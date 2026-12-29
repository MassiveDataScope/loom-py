"""The routes of ``app.rest.login`` and the encrypted cookies they keep in the browser.

Internal module: consumed by :meth:`loom.http.fastapi.runtime.RestDeclaration.mount_login`,
which imports it only when the section is set, so the ``login`` extra stays optional.
"""

from __future__ import annotations

import base64
import logging
import time as clock
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Final, Literal, Self

import msgspec
from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives.hashes import SHA256
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import RedirectResponse, Response
from fastapi.routing import APIRoute

from loom.http._asgi import HttpErrorResponse
from loom.http._cors import CorsConfig
from loom.http.auth.errors import AuthenticationUnavailable, InvalidCredentials
from loom.http.errors import HttpErrorMapper
from loom.http.event import HttpEvent
from loom.http.fastapi._response import MsgspecJSONResponse
from loom.http.login._authlib import AuthlibProvider
from loom.http.login._login import Attempt, Login
from loom.http.login._origins import Origins
from loom.http.login._session import Activity, Session
from loom.http.login.config import LoginConfig, LoginExpiry, LoginRoute
from loom.rest._selection import InterfaceCompilationError, RouteKey

_logger = logging.getLogger(__name__)

_ATTEMPT_SECONDS: Final = 600

_COOKIE_BYTES: Final = 4096
"""The largest name and value a browser must keep (RFC 6265 §6.1); a larger one is dropped."""


@dataclass(frozen=True, slots=True)
class EncryptedCookie[T: msgspec.Struct]:
    """A value only this application can read, kept by the browser.

    The ``__Host-`` prefix makes the browser refuse one written by another
    subdomain. The lifetime is also checked inside the encrypted value.

    Attributes:
        name: The name of the cookie.
        kind: The type of its value.
        seconds: How long it lasts.
        same_site: Whether it travels on a navigation coming from another site.
    """

    name: str
    kind: type[T]
    seconds: int
    same_site: Literal["lax", "strict"]
    _cipher: Fernet = field(repr=False)

    @classmethod
    def from_secret(
        cls,
        secret: str,
        name: str,
        kind: type[T],
        *,
        seconds: int,
        same_site: Literal["lax", "strict"],
    ) -> Self:
        """A cookie whose key is derived from *secret* for this name alone."""
        purpose = f"loom login cookie {name}".encode()
        key = HKDF(SHA256(), length=32, salt=None, info=purpose).derive(secret.encode())
        return cls(
            name=f"__Host-{name}",
            kind=kind,
            seconds=seconds,
            same_site=same_site,
            _cipher=Fernet(base64.urlsafe_b64encode(key)),
        )

    def read(self, request: Request) -> T | None:
        """The value *request* carries, or ``None`` when absent, altered or expired."""
        text = request.cookies.get(self.name)
        if text is None:
            return None
        try:
            return msgspec.json.decode(self._cipher.decrypt(text, ttl=self.seconds), type=self.kind)
        except (InvalidToken, msgspec.DecodeError):
            return None

    def write(self, response: Response, value: T) -> None:
        """Leave *value* in the browser that receives *response*.

        Raises:
            AuthenticationUnavailable: When it is too large for a browser to keep.
        """
        text = self._cipher.encrypt(msgspec.json.encode(value)).decode()
        if len(self.name) + len(text) > _COOKIE_BYTES:
            raise AuthenticationUnavailable(f"the cookie {self.name} is over {_COOKIE_BYTES} bytes")
        self._set(response, text, self.seconds)

    def clear(self, response: Response) -> None:
        """Remove the cookie from the browser that receives *response*."""
        self._set(response, "", 0)

    def _set(self, response: Response, text: str, seconds: int) -> None:
        response.set_cookie(
            self.name,
            text,
            max_age=seconds,
            path="/",
            secure=True,
            httponly=True,
            samesite=self.same_site,
        )


class SessionCookies:
    """The session of a browser: its key in one cookie and its last use in another.

    Apart, a page that renews the key and another that counts a use do not
    overwrite each other.

    Args:
        secret: What the keys of the cookies are derived from.
        expiry: How long a session lasts.
    """

    def __init__(self, secret: str, expiry: LoginExpiry) -> None:
        self._session = EncryptedCookie.from_secret(
            secret, "session", Session, seconds=expiry.total, same_site="strict"
        )
        self._activity = EncryptedCookie.from_secret(
            secret, "activity", Activity, seconds=expiry.idle, same_site="strict"
        )

    def read(self, request: Request) -> Session | None:
        """The session *request* carries, which may have ended, or ``None``."""
        session, activity = self._session.read(request), self._activity.read(request)
        if session is None or activity is None:
            return session
        return session.with_activity(activity)

    def write(self, response: Response, session: Session) -> None:
        """Leave *session* in the browser that receives *response*."""
        self.write_token(response, session)
        self.write_activity(response, session)

    def write_token(self, response: Response, session: Session) -> None:
        """Replace the key alone."""
        self._session.write(response, session)

    def write_activity(self, response: Response, session: Session) -> None:
        """Replace the last use alone."""
        self._activity.write(response, session.activity)

    def clear(self, response: Response) -> None:
        """Remove the session from the browser that receives *response*."""
        self._session.clear(response)
        self._activity.clear(response)


class LoginInterface:
    """The login of *config*, served to browsers.

    Args:
        config: The login settings.
        login: Signs people in at the provider.
        origins: The pages that may act on a session.
    """

    def __init__(self, config: LoginConfig, login: Login, origins: Origins) -> None:
        self._config = config
        self._login = login
        self._origins = origins
        self._errors = HttpErrorMapper()
        secret = config.client.secret.reveal()
        self._attempt = EncryptedCookie.from_secret(
            secret, "login", Attempt, seconds=_ATTEMPT_SECONDS, same_site="lax"
        )
        self._cookies = SessionCookies(secret, config.expiry)

    @classmethod
    def from_config(cls, config: LoginConfig, cors: CorsConfig | None = None) -> Self:
        """The login at the provider *config* names, for the origins *cors* lists too."""
        origins = Origins(config.origin, cors)
        return cls(config, Login(AuthlibProvider(config)), origins)

    def mount_on(self, app: FastAPI) -> None:
        """Register the routes ahead of every route already on *app*.

        Raises:
            InterfaceCompilationError: When an interface already declares one of them.
        """
        answers: dict[LoginRoute, Callable[..., Awaitable[Response]]] = {
            LoginRoute.LOGIN: self.start,
            LoginRoute.CALLBACK: self.callback,
            LoginRoute.TOKEN: self.token,
            LoginRoute.TIME: self.time,
            LoginRoute.EXTEND: self.extend,
            LoginRoute.LOGOUT: self.logout,
        }
        taken = {
            RouteKey(method, route.path)
            for route in app.router.routes
            if isinstance(route, APIRoute)
            for method in route.methods or ()
        }
        for route in LoginRoute:
            key = RouteKey(route.method, route.under(self._config.path))
            if key in taken:
                raise InterfaceCompilationError(
                    f"{key.label} is reserved for the login. Declare that interface under "
                    "another prefix, or change app.rest.login.path."
                )
            app.router.routes.insert(
                0,
                APIRoute(
                    key.full_path, answers[route], methods=[key.method], include_in_schema=False
                ),
            )

    async def start(self, back: str = "/", prompt: Literal["login"] | None = None) -> Response:
        """Send the person to the provider, to return to the page *back*."""
        page = self._config.page_at(back)
        if page is None:
            raise HTTPException(HTTPStatus.BAD_REQUEST, "'back' must be a page of this site.")
        attempt = Attempt.begin(page)
        try:
            response = self._redirect_to(await self._login.start(attempt, prompt=prompt))
            self._attempt.write(response, attempt)
        except AuthenticationUnavailable as outage:
            return self._report_outage(outage)
        return response

    async def callback(self, request: Request) -> Response:
        """Open the session of the person the provider sends back."""
        try:
            response = await self._open_session(request)
        except InvalidCredentials:
            _logger.info(HttpEvent.LOGIN_REFUSED)
            response = self._return_to_site("refused")
        except AuthenticationUnavailable as outage:
            response = self._report_outage(outage)
        self._attempt.clear(response)
        return response

    async def token(self, request: Request) -> Response:
        """Give the page a new access token; it does not count as a use of the session."""
        self._require_own_page(request)
        session = self._current(request, int(clock.time()))
        if session is None:
            return self._end()
        try:
            grant = await self._login.token(session)
        except InvalidCredentials:
            return self._end()
        except AuthenticationUnavailable:
            _logger.warning(HttpEvent.LOGIN_UNAVAILABLE, exc_info=True)
            raise
        response = self._answer({"token": grant.access, "seconds": grant.seconds})
        if grant.refresh is not None:
            self._cookies.write_token(response, session.with_token(grant.refresh))
        return response

    async def time(self, request: Request) -> Response:
        """Tell the page how long the session has left, without extending it.

        It clears no cookie: another site can open this address, and the
        browser then hides the cookies but would obey an order to delete them.
        """
        now = int(clock.time())
        session = self._current(request, now)
        return self._no_session() if session is None else self._time_left(session, now)

    async def extend(self, request: Request) -> Response:
        """Count a use of the session and tell the page how long it has left."""
        self._require_own_page(request)
        now = int(clock.time())
        session = self._current(request, now)
        if session is None:
            return self._end()
        used = session.used_at(now)
        response = self._time_left(used, now)
        self._cookies.write_activity(response, used)
        return response

    async def logout(self, request: Request) -> Response:
        """Close the session and tell the page where to go to leave the provider too."""
        self._require_own_page(request)
        address = await self._login.logout(self._cookies.read(request))
        response = self._answer({"address": address or self._config.origin})
        self._cookies.clear(response)
        return response

    def _require_own_page(self, request: Request) -> None:
        """Refuse a request another site makes with the cookies of the person."""
        if not self._origins.allows(request.headers):
            raise HttpErrorResponse(
                HTTPStatus.FORBIDDEN, "csrf_rejected", "The request comes from another site."
            ).to_exception(HTTPException)

    def _current(self, request: Request, now: int) -> Session | None:
        """The session of *request*, or ``None`` when it has none or it has ended."""
        session = self._cookies.read(request)
        if session is None or session.remaining(self._config.expiry, now=now) is None:
            return None
        return session

    def _end(self) -> Response:
        """Answer that there is no open session and forget what is left of it."""
        response = self._no_session()
        self._cookies.clear(response)
        return response

    def _no_session(self) -> Response:
        refusal = self._errors.response_for(InvalidCredentials("There is no open session."))
        return self._answer({"detail": refusal.detail()}, refusal.status)

    def _time_left(self, session: Session, now: int) -> Response:
        return self._answer(session.remaining(self._config.expiry, now=now))

    @staticmethod
    def _answer(content: object, status: HTTPStatus = HTTPStatus.OK) -> Response:
        return MsgspecJSONResponse(content, status, headers={"Cache-Control": "no-store"})

    async def _open_session(self, request: Request) -> Response:
        attempt = self._attempt.read(request)
        if attempt is None:
            raise InvalidCredentials()
        session = await self._login.callback(attempt, request.query_params, now=int(clock.time()))
        response = self._redirect_to(attempt.page)
        self._cookies.write(response, session)
        return response

    def _report_outage(self, outage: AuthenticationUnavailable) -> Response:
        _logger.warning(HttpEvent.LOGIN_UNAVAILABLE, exc_info=outage)
        return self._return_to_site("unavailable")

    def _return_to_site(self, outcome: str) -> Response:
        """Back to the web application, which tells the person what happened."""
        return self._redirect_to(f"{self._config.origin}/?login={outcome}")

    @staticmethod
    def _redirect_to(address: str) -> Response:
        return RedirectResponse(
            address, HTTPStatus.SEE_OTHER, headers={"Cache-Control": "no-store"}
        )
