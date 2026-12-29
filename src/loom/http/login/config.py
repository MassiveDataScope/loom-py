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
            ``url`` has a path, ``path`` is not a plain path, ``client.id`` is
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
        if not _is_safe_address(self.issuer) or any(urlsplit(self.issuer)[3:]):
            raise ConfigError(
                "login.issuer must be an https URL without query or fragment; "
                "only localhost may be http"
            )
        if not _is_safe_address(self.origin) or any(urlsplit(self.origin)[2:]):
            raise ConfigError("login.url must be an https origin, such as https://shop.example.com")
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
            page = urlsplit(urljoin(f"{self.origin}/", back))
            home = urlsplit(self.origin)
            is_inside = (page.scheme, page.hostname, page.port) == (
                home.scheme,
                home.hostname,
                home.port,
            )
        except ValueError:
            return None
        return page.geturl() if is_inside and "@" not in page.netloc else None


def _is_safe_address(url: str) -> bool:
    try:
        parts = urlsplit(url)
        host, port = parts.hostname, parts.port
    except ValueError:
        return False
    is_plain = bool(host) and port != 0 and "@" not in parts.netloc
    return is_plain and (
        parts.scheme == "https" or (parts.scheme == "http" and host in _LOCAL_HOSTS)
    )
