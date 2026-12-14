"""Serve an error through a generated route and observe it at the wire and at a handler."""

from __future__ import annotations

import asyncio
from typing import Any, cast

import pytest
import starlette.exceptions
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from loom.core.config import ConfigContext
from loom.core.di.container import LoomContainer
from loom.core.errors import CodedError
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.http.fastapi.runtime import RestDeclaration
from loom.rest.model import RestInterface, RestRoute
from loom.testing import HttpTestHarness, make
from loom.testing.in_memory import InMemoryRepository
from tests.helpers.asgi import TRACE_ID, AsgiRecorder, HttpExceptionRecorder, http_scope
from tests.helpers.composition import composition_project

_PATH = "/orders/1"


class ServedOrder(BaseModel):
    __tablename__ = "served_orders"

    id: int = ColumnField(primary_key=True, autoincrement=True)


class GetServedOrder(UseCase[ServedOrder, ServedOrder | None]):
    read_only = True

    async def execute(self, order_id: str) -> ServedOrder | None:
        return await self.main_repo.get_by_id(int(order_id))


class ServedOrderInterface(RestInterface[ServedOrder]):
    prefix = "/orders"
    routes = (make(RestRoute, use_case=GetServedOrder, method="GET", path="/{order_id}"),)


class ServedError:
    """An application whose ``GET /orders/1`` raises the error it is given.

    The request carries :data:`TRACE_ID` as its request id, so every reply names it.
    """

    trace_id = TRACE_ID

    def __init__(self, container: LoomContainer) -> None:
        config = ConfigContext.from_dict({"app": {"name": "served-error", "packages": [__name__]}})
        _, self._declaration = RestDeclaration.compose(composition_project(config))
        self._container = container
        self._declaration.resolve_auth(container)

    def app_raising(self, error: CodedError) -> TestClient:
        """Return the application, built for *error*."""
        harness = HttpTestHarness()
        harness.inject_repo(ServedOrder, InMemoryRepository(ServedOrder))
        harness.force_error(ServedOrder, "get_by_id", error)
        client = harness.build_app(interfaces=[ServedOrderInterface])
        self._declaration.mount_request_stack(cast(FastAPI, client.app), self._container)
        return client

    def get(self, error: CodedError) -> Any:
        """Return the client's response to the request that raises *error*."""
        return self.app_raising(error).get(_PATH, headers={"x-request-id": self.trace_id})

    def raw_reply(self, error: CodedError) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
        """Return the status, headers and body bytes ASGI receives for *error*."""
        scope = http_scope(
            path=_PATH,
            raw_path=_PATH.encode(),
            query_string=b"",
            headers=[(b"x-request-id", self.trace_id.encode())],
        )
        start, body = asyncio.run(AsgiRecorder(body=b"").call(self.app_raising(error).app, scope))
        return int(start["status"]), list(start["headers"]), body["body"]

    def handled(self, error: CodedError) -> starlette.exceptions.HTTPException:
        """Return the ``HTTPException`` a user-registered handler receives for *error*."""
        recorder = HttpExceptionRecorder()
        client = self.app_raising(error)
        cast(FastAPI, client.app).add_exception_handler(HTTPException, recorder)
        client.get(_PATH, headers={"x-request-id": self.trace_id})
        [seen] = recorder.seen
        return seen


@pytest.fixture
def served_error(sealed_container: LoomContainer) -> ServedError:
    """An application raising a given error, with its wire and handler observations."""
    return ServedError(sealed_container)
