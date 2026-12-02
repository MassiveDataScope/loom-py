"""Serve an error through a generated route and observe it at the wire and at a handler."""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import HTTPException
from fastapi.testclient import TestClient

from loom.core.errors import CodedError
from loom.rest.middleware import TraceIdMiddleware
from loom.testing import HttpTestHarness
from tests.helpers.asgi import HttpExceptionRecorder
from tests.integration.fake_repo.product.fake import InMemoryProductRepository
from tests.integration.fake_repo.product.interface import ProductRestInterface
from tests.integration.fake_repo.product.model import Product

TRACE_ID = "equivalence-trace"
_PATH = b"/products/1"


def app_raising(error: CodedError) -> TestClient:
    """Return an app whose ``GET /products/1`` raises *error* from the use case."""
    harness = HttpTestHarness()
    harness.inject_repo(Product, InMemoryProductRepository())
    harness.force_error(Product, "get_by_id", error)
    return harness.build_app(interfaces=[ProductRestInterface], middleware=[TraceIdMiddleware])


def raw_reply(error: CodedError) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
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
        "headers": [(b"x-request-id", TRACE_ID.encode())],
        "client": ("testclient", 50000),
        "server": ("testserver", 80),
        "scheme": "http",
        "root_path": "",
    }
    asyncio.run(app_raising(error).app(scope, receive, send))  # type: ignore[arg-type]
    start, body = sent
    return int(start["status"]), list(start["headers"]), body["body"]


def handled_exception(error: CodedError) -> HTTPException:
    """Return the ``HTTPException`` a user-registered handler receives for *error*."""
    recorder = HttpExceptionRecorder()
    client = app_raising(error)
    client.app.add_exception_handler(HTTPException, recorder)  # type: ignore[attr-defined]
    client.get("/products/1", headers={"x-request-id": TRACE_ID})
    [seen] = recorder.seen
    return seen
