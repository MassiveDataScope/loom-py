"""Serve the requests of a test client as a stated caller."""

from __future__ import annotations

from dataclasses import dataclass

import httpx

from loom.core.errors import InvalidValue
from loom.core.identity import RESERVED_ATTRIBUTE_PREFIX, Identity
from loom.http.auth.middleware import AuthenticationMiddleware


@dataclass(frozen=True)
class CallerTransport(httpx.BaseTransport):
    """Sends each request through *inner* as *identity*; closing it leaves *inner* open.

    Raises:
        InvalidValue: When *identity* holds an attribute only loom sets, which no
            mechanism could have verified.
    """

    inner: httpx.BaseTransport
    identity: Identity

    def __post_init__(self) -> None:
        reserved = sorted(
            name for name in self.identity.attributes if name.startswith(RESERVED_ATTRIBUTE_PREFIX)
        )
        if reserved:
            raise InvalidValue(f"a caller cannot state {reserved}: only loom sets them")

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        with AuthenticationMiddleware.stating(self.identity):
            return self.inner.handle_request(request)
