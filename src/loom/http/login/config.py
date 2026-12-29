"""The ``app.rest.login`` section and the routes it opens."""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Final
from urllib.parse import urljoin, urlsplit

import msgspec

from loom.core.config.errors import ConfigError
from loom.core.model.redaction import Dsn, Secret
from loom.core.model.struct import LoomFrozenStruct

__all__ = ["LoginClient", "LoginConfig", "LoginExpiry"]

_LOCAL_HOSTS: Final = frozenset({"localhost", "127.0.0.1"})

DEFAULT_PATH: Final = "/auth"
"""Where the login routes hang from when ``path`` is left out."""

type Seconds = Annotated[int, msgspec.Meta(gt=0)]


class LoginRoute(StrEnum):
    """The routes of a login, each named as the last part of its path."""

    LOGIN = "login"
    CALLBACK = "callback"
    TOKEN = "token"  # noqa: S105
    TIME = "time"
    EXTEND = "extend"
    LOGOUT = "logout"

    @property
    def method(self) -> str:
        """The HTTP method it answers."""
        changes = {LoginRoute.TOKEN, LoginRoute.EXTEND, LoginRoute.LOGOUT}
        return "POST" if self in changes else "GET"

    def under(self, path: str) -> str:
        """Its full path when the login hangs from *path*."""
        return f"{path}/{self}"


class LoginClient(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The application as its identity provider knows it.

    Attributes:
        id: The client id, which is public.
        secret: The client secret. The cookies are encrypted with keys derived from it.
    """

    id: str
    secret: Secret[str]


class LoginExpiry(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """How long a session lasts, in seconds.

    Attributes:
        idle: Time without use that ends it.
        total: Time that ends it however much it is used.
    """

    idle: Seconds = 3600
    total: Seconds = 43200


class LoginConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The login of a web application through an OpenID Connect provider.

    Binds from ``app.rest.login``. Without the section no route is mounted and
    no cookie is written.

    Attributes:
        issuer: The provider, whose addresses are read from its discovery document.
        client: The application's client at the provider.
        url: The address people open, with no path.
        scopes: What the login asks for; ``openid`` is required.
        path: Where the routes hang from.
        expiry: How long a session lasts.

    Raises:
        ConfigError: When an address is not https (``localhost`` may be http),
            ``url`` is not written as a browser does, ``path`` is not a plain path, ``client.id`` is
            blank, ``scopes`` lacks ``openid``, or the idle time is over the total.

    Example YAML::

        app:
          rest:
            login:
              issuer: https://idp.example.com
              client: {id: shop-web, secret: "${secrets:login}"}
              url: https://shop.example.com
    """

    issuer: str
    client: LoginClient
    url: Dsn
    scopes: tuple[str, ...] = ("openid",)
    path: str = DEFAULT_PATH
    expiry: LoginExpiry = LoginExpiry()

    def __post_init__(self) -> None:
        if _origin_of(self.issuer) is None or any(urlsplit(self.issuer)[3:]):
            raise ConfigError(
                "login.issuer must be an https URL without query or fragment; "
                "only localhost may be http"
            )
        if _origin_of(self.origin) != self.origin:
            raise ConfigError(
                "login.url must be an https origin in lower case, without path or default port, "
                "such as https://shop.example.com"
            )
        if not self.path.startswith("/") or self.path.endswith("/") or set(self.path) & set("{}?#"):
            raise ConfigError("login.path must be a plain path, such as /auth")
        if not self.client.id.strip():
            raise ConfigError("login.client.id must not be blank")
        if "openid" not in self.scopes:
            raise ConfigError("login.scopes must include 'openid'")
        if self.expiry.idle > self.expiry.total:
            raise ConfigError("login.expiry.idle must not be over login.expiry.total")

    @property
    def origin(self) -> str:
        """The scheme, host and port of the web application."""
        return self.url.reveal().rstrip("/")

    @property
    def callback(self) -> str:
        """The address the provider sends people back to, to register there as it is."""
        return f"{self.origin}{LoginRoute.CALLBACK.under(self.path)}"

    def page_at(self, back: str) -> str | None:
        """The page *back* names in the web application, or ``None`` when it is outside it."""
        if "\\" in back or not back.isprintable():
            return None
        try:
            page = urljoin(f"{self.origin}/", back)
        except ValueError:
            return None
        return page if _origin_of(page) == self.origin else None


def _origin_of(url: str) -> str | None:
    """The origin of *url* as a browser writes it (RFC 6454 §6.1), or ``None`` if it is unsafe.

    An unsafe address is not https (``localhost`` may be http), carries
    credentials or is malformed.
    """
    try:
        parts = urlsplit(url)
        host, port = parts.hostname, parts.port
    except ValueError:
        return None
    default_port = {"https": 443, "http": 80 if host in _LOCAL_HOSTS else None}.get(parts.scheme)
    if not host or default_port is None or port == 0 or "@" in parts.netloc:
        return None
    return f"{parts.scheme}://{parts.netloc.lower().removesuffix(f':{default_port}')}"
