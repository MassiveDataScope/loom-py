"""SDK-backed A2A doubles: a card and reply stub reached through the real adapter."""

from __future__ import annotations

import json
from typing import Any

import httpx

from loom.ai.compiler import CompiledA2ACapability
from loom.ai.engines.pydantic_ai.extras.a2a import RemoteAgent
from loom.testing import make
from tests.helpers.a2a import REMOTE_AGENT, REMOTE_URL, a2a_capability

_CARD = {
    "protocolVersion": "0.3.0",
    "name": REMOTE_AGENT,
    "description": "A test agent.",
    "version": "1.0.0",
    "url": REMOTE_URL,
    "capabilities": {},
    "defaultInputModes": ["text/plain"],
    "defaultOutputModes": ["text/plain", "application/json"],
}


class A2AStub:
    """Serve a card and one JSON-RPC payload over a mock HTTP transport."""

    def __init__(
        self,
        *,
        payload: dict[str, Any] | None = None,
        card_status: int = 200,
        failure: Exception | None = None,
        skills: tuple[str, ...] = (),
    ) -> None:
        self.payload = payload
        self.card_status = card_status
        self.failure = failure
        self.card = {**_CARD, "skills": [self._skill(name) for name in skills]}

    @classmethod
    async def answer(cls, reply: dict[str, Any]) -> str:
        """Serve the specified result to one real SDK send."""
        return await cls(payload={"result": reply}).sender()(a2a_capability(), "hello")

    def sender(self) -> A2ASender:
        return A2ASender(self.transport())

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.failure is not None:
            raise self.failure
        if request.method == "GET":
            return httpx.Response(self.card_status, json=self.card)
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": json.loads(request.content)["id"],
                **(self.payload or {}),
            },
        )

    @staticmethod
    def _skill(name: str) -> dict[str, Any]:
        return {"id": name, "name": name, "description": "A test skill.", "tags": []}


class A2ASender:
    """Reach a grant through the real adapter with the test transport."""

    def __init__(self, transport: httpx.AsyncBaseTransport) -> None:
        self.transport = transport

    async def __call__(self, capability: CompiledA2ACapability, prompt: str) -> str:
        return await make(RemoteAgent, capability=capability, transport=self.transport).answer(
            prompt
        )
