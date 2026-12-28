"""Serve the requests of a test client as a stated caller."""

from __future__ import annotations

from dataclasses import dataclass

import httpx

from loom.core.identity import Identity
from loom.http.auth.middleware import RequestCaller


@dataclass(frozen=True)
class CallerTransport(httpx.BaseTransport):
    """Sends each request through *inner* as *identity*; closing it leaves *inner* open."""

    inner: httpx.BaseTransport
    identity: Identity

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        with RequestCaller.standing_in(self.identity):
            return self.inner.handle_request(request)
