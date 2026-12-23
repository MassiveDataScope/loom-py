"""HTTP doubles and wire fixtures for outbound A2A tests."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any

import httpx

from loom.ai.compiler import CompiledA2ACapability
from loom.ai.engines.pydantic_ai._a2a import RemoteSender
from loom.core.execution import ExecutionScope
from loom.core.identity import Identity
from loom.core.model.redaction import Secret
from loom.testing import make
from tests.helpers.agents import CapabilityDepsFactory
from tests.helpers.pydantic_ai_engine import ScriptedToolModel

REMOTE_AGENT = "market"
REMOTE_TOOL = "a2a_market"
REMOTE_URL = "https://agents.example.com/market"
ANALYST = Identity(subject="user-1", roles=("analyst",), mechanism="test")
HTTP_STATUS = "http.response.status_code"
CARD_UNAUTHORIZED = {"error.type": "httpx.HTTPStatusError", HTTP_STATUS: 401}
CONNECTION_REFUSED = {"error.type": "httpx.ConnectError"}
CANARY = "untrusted-reply-canary"
NO_CONTENT = "the reply carries no content"
UNSUPPORTED_PART = "a part is neither text nor data"
FAILED_TASK = "the task is not completed: TASK_STATE_FAILED"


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
    """A sender that violates the sender contract with a foreign error."""

    async def __call__(self, capability: CompiledA2ACapability, prompt: str) -> str:
        raise LookalikeError(CANARY)


def a2a_capability(
    *,
    agent: str = REMOTE_AGENT,
    url: str = REMOTE_URL,
    include: tuple[str, ...] = (),
    exclude: tuple[str, ...] = (),
    headers_ref: Secret | None = None,
) -> CompiledA2ACapability:
    """Compile-equivalent grant of one registered remote agent."""
    return make(
        CompiledA2ACapability,
        agent=agent,
        url=url,
        include=include,
        exclude=exclude,
        headers_ref=headers_ref,
    )


def delegating_model(prompt: str = "summarise the market") -> ScriptedToolModel:
    """A model whose single tool call delegates to the remote agent."""
    return ScriptedToolModel(calls=((REMOTE_TOOL, {"prompt": prompt}),))


_DEFAULT_GRANT = a2a_capability()


class Delegation:
    """Run one delegation and observe what the model received."""

    def __init__(self) -> None:
        self.model = delegating_model("hello")

    async def run(self, send: RemoteSender, grant: CompiledA2ACapability = _DEFAULT_GRANT) -> None:
        engine = self.model.engine(
            capabilities=(grant,), deps=CapabilityDepsFactory(), remote_sender=send
        )
        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)


class RecordingSender:
    """A sender that records the grant and prompt received."""

    def __init__(self, answer: str) -> None:
        self.answer = answer
        self.seen: list[tuple[str, str]] = []

    async def __call__(self, capability: CompiledA2ACapability, prompt: str) -> str:
        self.seen.append((capability.url, prompt))
        return self.answer

    @staticmethod
    async def hanging(capability: CompiledA2ACapability, prompt: str) -> str:
        await asyncio.sleep(30)
        raise AssertionError("the tool timeout did not cancel the delegation")
