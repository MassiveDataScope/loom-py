"""Which pages may act on a session: the protection against cross-site requests."""

from __future__ import annotations

from collections.abc import Mapping

from loom.core.config.errors import ConfigError
from loom.http._cors import WILDCARD_ORIGIN, CorsConfig


class Origins:
    """The web application and the other origins CORS lets call it.

    A browser names on its own where a request comes from, and a page cannot
    change it, so a cookie sent on behalf of another site is recognised.

    Args:
        own: The origin of the web application.
        cors: The CORS settings, if any.

    Raises:
        ConfigError: When CORS allows origins it does not name one by one.
    """

    def __init__(self, own: str, cors: CorsConfig | None = None) -> None:
        others = () if cors is None else cors.allow_origins
        if WILDCARD_ORIGIN in others or (cors is not None and cors.allow_origin_regex):
            raise ConfigError(
                "app.rest.login needs exact origins in app.rest.cors.allow_origins, "
                "without '*' or allow_origin_regex"
            )
        self._allowed = frozenset({own, *others})

    def allows(self, headers: Mapping[str, str]) -> bool:
        """Whether *headers* prove the request comes from one of them."""
        return (
            headers.get("sec-fetch-site") == "same-origin" or headers.get("origin") in self._allowed
        )
