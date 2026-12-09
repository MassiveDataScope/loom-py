"""Serve an error through a generated route and observe it at the wire and at a handler."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from loom.core.config import ConfigContext
from loom.core.errors import CodedError
from loom.http.fastapi.runtime import RestDeclaration
from loom.testing import HttpTestHarness
from tests.helpers.asgi import HttpExceptionRecorder
from tests.helpers.composition import composition_project
from tests.integration.fake_repo.product.fake import InMemoryProductRepository
from tests.integration.fake_repo.product.interface import ProductRestInterface
from tests.integration.fake_repo.product.model import Product

_PATH = b"/products/1"


class ServedError:
    """An application whose ``GET /products/1`` raises the error it is given.

    The request carries ``trace_id`` as its request id, so every reply names it.
    """

    trace_id = "equivalence-trace"

    def __init__(self) -> None:
        config = ConfigContext.from_dict(
            {"app": {"name": "served-error", "packages": [ProductRestInterface.__module__]}}
        )
        _, self._declaration = RestDeclaration.compose(composition_project(config))

    def app_raising(self, error: CodedError) -> TestClient:
        """Return the application, built for *error*."""
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryProductRepository())
        harness.force_error(Product, "get_by_id", error)
        client = harness.build_app(interfaces=[ProductRestInterface])
        self._declaration.mount_request_stack(client.app)  # type: ignore[arg-type]
        return client

    def get(self, error: CodedError) -> Any:
        """Return the client's response to the request that raises *error*."""
        return self.app_raising(error).get("/products/1", headers={"x-request-id": self.trace_id})

    def raw_reply(self, error: CodedError) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
        """Return the status, headers and body bytes ASGI receives for *error*."""
        sent: list[dict[str, Any]] = []

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: dict[str, Any]) -> None:
            sent.append(message)

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "path": _PATH.decode(),
            "raw_path": _PATH,
            "query_string": b"",
            "headers": [(b"x-request-id", self.trace_id.encode())],
            "client": ("testclient", 50000),
            "server": ("testserver", 80),
            "scheme": "http",
            "root_path": "",
        }
        asyncio.run(self.app_raising(error).app(scope, receive, send))  # type: ignore[arg-type]
        start, body = sent
        return int(start["status"]), list(start["headers"]), body["body"]

    def handled(self, error: CodedError) -> HTTPException:
        """Return the ``HTTPException`` a user-registered handler receives for *error*."""
        recorder = HttpExceptionRecorder()
        client = self.app_raising(error)
        client.app.add_exception_handler(HTTPException, recorder)  # type: ignore[attr-defined]
        client.get("/products/1", headers={"x-request-id": self.trace_id})
        [seen] = recorder.seen
        return seen


@pytest.fixture
def served_error() -> ServedError:
    """An application raising a given error, with its wire and handler observations."""
    return ServedError()
