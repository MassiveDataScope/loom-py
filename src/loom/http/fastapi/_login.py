"""The routes of ``app.rest.login`` and the encrypted cookies they keep in the browser.

Internal module: consumed by :meth:`loom.http.fastapi.runtime.RestDeclaration.mount_login`,
which imports it only when the section is set, so the ``login`` extra stays optional.
"""

from __future__ import annotations

import base64
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Final, Generic, Literal, Self, TypeVar

import msgspec
from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives.hashes import SHA256
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import RedirectResponse, Response
from fastapi.routing import APIRoute

from loom.core.errors.summary import ErrorSummary
from loom.http.auth.errors import AuthenticationUnavailable, InvalidCredentials
from loom.http.event import HttpEvent
from loom.http.login._authlib import AuthlibProvider
from loom.http.login._login import Attempt, Login
from loom.http.login._session import Activity, Session
from loom.http.login.config import LoginConfig, LoginRoute
from loom.rest._selection import InterfaceCompilationError, RouteKey

_logger = logging.getLogger(__name__)

_ATTEMPT_SECONDS: Final = 600

T = TypeVar("T", bound=msgspec.Struct)


@dataclass(frozen=True, slots=True)
class EncryptedCookie(Generic[T]):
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
    def keyed(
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
        """Leave *value* in the browser that receives *response*."""
        text = self._cipher.encrypt(msgspec.json.encode(value)).decode()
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


class LoginRoutes:
    """The login of *config*, served to browsers.

    Args:
        config: The login settings.
        login: Signs people in at the provider.
    """

    def __init__(self, config: LoginConfig, login: Login) -> None:
        self._config = config
        self._login = login
        secret, expiry = config.client.secret.reveal(), config.expiry
        self._attempt = EncryptedCookie.keyed(
            secret, "login", Attempt, seconds=_ATTEMPT_SECONDS, same_site="lax"
        )
        self._session = EncryptedCookie.keyed(
            secret, "session", Session, seconds=expiry.total, same_site="strict"
        )
        self._activity = EncryptedCookie.keyed(
            secret, "activity", Activity, seconds=expiry.idle, same_site="strict"
        )

    @classmethod
    def from_config(cls, config: LoginConfig) -> Self:
        """The routes that sign people in at the provider *config* names."""
        return cls(config, Login(AuthlibProvider(config)))

    def mount_on(self, app: FastAPI) -> None:
        """Register the routes ahead of every route already on *app*.

        Raises:
            InterfaceCompilationError: When an interface already declares one of them.
        """
        answers: dict[LoginRoute, Callable[..., Awaitable[Response]]] = {
            LoginRoute.LOGIN: self.start,
            LoginRoute.CALLBACK: self.callback,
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
            address = await self._login.start(attempt, prompt=prompt)
        except AuthenticationUnavailable as outage:
            return self._failed(outage)
        response = self._sent_to(address)
        self._attempt.write(response, attempt)
        return response

    async def callback(self, request: Request) -> Response:
        """Open the session of the person the provider sends back."""
        attempt = self._attempt.read(request)
        try:
            session = await self._login.callback(
                attempt, request.query_params, now=int(time.time())
            )
        except (InvalidCredentials, AuthenticationUnavailable) as failure:
            response = self._failed(failure)
        else:
            response = self._sent_to(attempt.page if attempt else self._config.origin)
            self._session.write(response, session)
            self._activity.write(response, session.first_use)
        self._attempt.clear(response)
        return response

    def _failed(self, failure: InvalidCredentials | AuthenticationUnavailable) -> Response:
        """Back to the web application, which tells the person what happened."""
        is_outage = isinstance(failure, AuthenticationUnavailable)
        event = HttpEvent.LOGIN_UNAVAILABLE if is_outage else HttpEvent.LOGIN_REFUSED
        _logger.log(
            logging.WARNING if is_outage else logging.INFO,
            event,
            extra=ErrorSummary.of(failure).fields(),
            exc_info=failure if is_outage else None,
        )
        reason = "unavailable" if is_outage else "refused"
        return self._sent_to(f"{self._config.origin}/?login={reason}")

    @staticmethod
    def _sent_to(address: str) -> Response:
        return RedirectResponse(
            address, HTTPStatus.SEE_OTHER, headers={"Cache-Control": "no-store"}
        )
