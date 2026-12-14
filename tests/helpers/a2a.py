"""HTTP doubles and wire fixtures for outbound A2A tests."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

import httpx

from loom.ai.compiler import CompiledA2ACapability
from loom.ai.engines.pydantic_ai.extras.a2a import RemoteAgent
from loom.testing import make

REMOTE_URL = "https://agents.example.com/market"
CANARY = "untrusted-reply-canary"
NO_CONTENT = "the reply carries no content"
UNSUPPORTED_PART = "a part is neither text nor data"
FAILED_TASK = "the task is not completed: TASK_STATE_FAILED"

_CARD = {
    "protocolVersion": "0.3.0",
    "name": "market",
    "description": "A test agent.",
    "version": "1.0.0",
    "url": REMOTE_URL,
    "capabilities": {},
    "defaultInputModes": ["text/plain"],
    "defaultOutputModes": ["text/plain", "application/json"],
    "skills": [],
}


class A2AWire:
    """Construct 0.3 wire results independently of the SDK and Loom."""

    @staticmethod
    def text(value: str) -> dict[str, Any]:
        return {"kind": "text", "text": value}

    @staticmethod
    def data(**value: Any) -> dict[str, Any]:
        return {"kind": "data", "data": value}

    @staticmethod
    def task(*groups: list[dict[str, Any]], state: str = "completed") -> dict[str, Any]:
        return {
            "kind": "task",
            "id": "task",
            "contextId": "context",
            "status": {"state": state},
            "artifacts": [
                {"artifactId": str(index), "parts": parts} for index, parts in enumerate(groups)
            ],
        }

    @staticmethod
    def message(*parts: dict[str, Any]) -> dict[str, Any]:
        return {"kind": "message", "messageId": "message", "role": "agent", "parts": list(parts)}


class A2AStub:
    """Serve a card and one JSON-RPC payload over a mock HTTP transport."""

    def __init__(
        self,
        *,
        payload: dict[str, Any] | None = None,
        card_status: int = 200,
        failure: Exception | None = None,
    ) -> None:
        self.payload = payload
        self.card_status = card_status
        self.failure = failure

    @classmethod
    async def answer(cls, reply: dict[str, Any]) -> str:
        """Serve the specified result to one real SDK send."""
        sender = A2ASender(cls(payload={"result": reply}).transport())
        grant = make(CompiledA2ACapability, agent="market", url=REMOTE_URL)
        return await sender(grant, "hello")

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.failure is not None:
            raise self.failure
        if request.method == "GET":
            return httpx.Response(self.card_status, json=_CARD)
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": json.loads(request.content)["id"],
                **(self.payload or {}),
            },
        )


class A2ASender:
    """Reach a grant through the real adapter with the test transport."""

    def __init__(self, transport: httpx.AsyncBaseTransport) -> None:
        self.transport = transport

    async def __call__(self, capability: CompiledA2ACapability, prompt: str) -> str:
        return await make(RemoteAgent, capability=capability, transport=self.transport).answer(
            prompt
        )


class CallerTransport(httpx.ASGITransport):
    """Supply the caller's headers to the app for the card fetch and send."""

    def __init__(self, app: Any, headers: Mapping[str, str]) -> None:
        super().__init__(app=app)
        self.headers = headers

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        request.headers.update(self.headers)
        return await super().handle_async_request(request)


class LookalikeError(Exception):
    """A foreign exception with HTTP-like attributes."""

    response = httpx.Response(401)


class LookalikeSender:
    """A falsey sender that violates the sender contract with a foreign error."""

    def __bool__(self) -> bool:
        return False

    async def __call__(self, capability: CompiledA2ACapability, prompt: str) -> str:
        raise LookalikeError(CANARY)
