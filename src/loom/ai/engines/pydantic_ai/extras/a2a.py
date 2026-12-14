"""The A2A client (``ai-a2a`` extra): one session against a remote agent, and one delegation.

The remote agent's credential is applied to the HTTP client itself, not to a
single request, so **every** call carries it — the card fetch included. The
card is the first request made, and an agent that authenticates its card
endpoint would otherwise fail start-up before a skill was ever called. The
credential is resolved by :mod:`loom.ai.remote_auth`, the same registry the
MCP transport uses; this module only carries the result to the client.

**The remote agent's reply is untrusted input.** It is returned as a
tool *value*, never merged into instructions; it is never logged; and no byte
of it reaches an error message, so a remote agent cannot dictate what the
calling model or the caller is told about a failure.
"""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator, Iterable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from typing import Final, Self

import httpx
from a2a.client import A2ACardResolver, Client, ClientConfig, ClientFactory
from a2a.helpers import get_data_parts, new_text_message
from a2a.types.a2a_pb2 import AgentCard, Part, Role, SendMessageRequest, StreamResponse, TaskState

from loom.ai._filters import matches, select_names
from loom.ai.compiler import CompiledA2ACapability
from loom.ai.engines.pydantic_ai._a2a import RemoteReplyError, RemoteTransportError
from loom.ai.remote_auth import headers_from_ref, shared_a2a_auth
from loom.core.config.errors import ConfigError
from loom.core.errors.summary import ErrorSummary

__all__ = ["RemoteAgent", "RemoteReply", "create_a2a_client", "send_to_remote_agent"]

_ACCEPTED_OUTPUT_MODES: Final[tuple[str, ...]] = ("text/plain", "application/json")
"""Output modes named explicitly: some servers refuse a request that omits them."""

_NO_CONTENT = "the reply carries no content"


@dataclass(frozen=True, slots=True)
class RemoteAgent:
    """One granted remote agent reached through the A2A SDK.

    Args:
        capability: The grant declaring the URL, credential and skill filter.
        transport: Optional HTTP transport passed through to httpx.
    """

    capability: CompiledA2ACapability
    transport: httpx.AsyncBaseTransport | None = None

    def http_client(self) -> httpx.AsyncClient:
        """Build the HTTP client of one grant, carrying the credential it declared.

        Fixed headers from ``headers_ref``, or the object the named strategy
        builds — one instance per configured agent, shared by every agent granted
        it.  Both are set on the client, so the card fetch presents them exactly as
        the delegations that follow do.  A remote agent that declares neither is
        connected exactly as before, which is what lets one artifact move between
        environments unchanged.

        Returns:
            The unopened client the card resolver and the session both speak
            through; the caller closes it.

        Raises:
            AgentCompilationError: When the ``headers_ref`` payload is not one
                ``Name=value`` pair, or the named strategy cannot be built.
        """
        component = f"a2a agent '{self.capability.agent}'"
        return httpx.AsyncClient(
            headers=headers_from_ref(component, self.capability.headers_ref),
            auth=shared_a2a_auth(self.capability.agent, self.capability.auth),
            transport=self.transport,
        )

    @asynccontextmanager
    async def session(self) -> AsyncGenerator[Client]:
        """Open one session against a remote agent, card fetched and checked.

        Nothing happens until the context is entered, so the host's start-up
        deadline bounds the whole of it and a failure is reported as a coded
        start-up issue.

        Yields:
            The connected client, closed together with its HTTP client on exit.

        Raises:
            AgentCompilationError: When the grant's credential cannot be resolved.
            AgentCardResolutionError: When the card cannot be fetched, decoded or
                validated.
            ValueError: When the card advertises no transport this client speaks,
                or advertises no skill the grant's filter selects.
        """
        async with self.http_client() as http_client:
            card = await A2ACardResolver(http_client, self.capability.url).get_agent_card()
            self._reject_ungranted(card)
            config = ClientConfig(
                streaming=False,
                httpx_client=http_client,
                accepted_output_modes=list(_ACCEPTED_OUTPUT_MODES),
            )
            async with ClientFactory(config).create(card) as client:
                yield client

    def _reject_ungranted(self, card: AgentCard) -> None:
        """Refuse a card the grant's skill filter does not usefully select from.

        Two failures are distinguished, most specific first: an ``include`` pattern
        that matches no advertised skill — the artifact asked for something this
        remote does not have — and, failing that, a filter whose ``exclude`` leaves
        nothing selected. Only patterns the artifact already carries are reported:
        the card is untrusted input, so no text of it reaches the
        start-up issue.
        """
        if not self.capability.include and not self.capability.exclude:
            return
        advertised = tuple(skill.id for skill in card.skills)
        unmatched = tuple(
            pattern for pattern in self.capability.include if not _matches_any(pattern, advertised)
        )
        if unmatched:
            raise ConfigError(
                f"the card advertises nothing matching the granted skills: {', '.join(unmatched)}"
            )
        if not select_names(
            advertised, include=self.capability.include, exclude=self.capability.exclude
        ):
            raise ConfigError("the card advertises no skill matching the granted filter")

    async def answer(self, prompt: str) -> str:
        """Send one prompt and return the remote agent's answer as text.

        Raises:
            RemoteReplyError: The reply carries no usable answer.
            RemoteTransportError: The card, connection or protocol failed.
        """
        request = SendMessageRequest(message=new_text_message(prompt, role=Role.ROLE_USER))
        try:
            async with self.session() as client:
                responses = [response async for response in client.send_message(request)]
        except Exception as exc:
            failure = self._transport_error(exc)
        else:
            return RemoteReply.from_sdk(responses).text()
        raise failure

    @staticmethod
    def _transport_error(exc: Exception) -> RemoteTransportError:
        """Name the failure under the SDK's single wrapper, leaving its text behind."""
        cause = exc.__cause__ or exc
        status = cause.response.status_code if isinstance(cause, httpx.HTTPStatusError) else None
        return RemoteTransportError(ErrorSummary.of(cause).type, status)


@dataclass(frozen=True, slots=True)
class RemoteReply:
    """What a remote agent answered, grouped by message or artifact."""

    groups: tuple[tuple[str, ...], ...]

    @classmethod
    def from_sdk(cls, responses: Iterable[StreamResponse]) -> Self:
        """Read the answer parts of one non-streaming send.

        Raises:
            RemoteReplyError: A task is incomplete or a part is neither text nor data.
        """
        return cls(
            tuple(
                tuple(cls._part_text(part) for part in parts)
                for response in responses
                for parts in cls._answer_parts(response)
            )
        )

    def text(self) -> str:
        """Return the joined answer, preserving empty parts inside each group.

        Raises:
            RemoteReplyError: The answer is blank.
        """
        groups = ("\n".join(group) for group in self.groups)
        answer = "\n".join(group for group in groups if group)
        if not answer.strip():
            raise RemoteReplyError(_NO_CONTENT)
        return answer

    @staticmethod
    def _answer_parts(response: StreamResponse) -> Sequence[Sequence[Part]]:
        """Read the parts of a message or the artifacts of a completed task."""
        if response.HasField("message"):
            return (response.message.parts,)
        if not response.HasField("task"):
            raise RemoteReplyError(_NO_CONTENT)
        state = response.task.status.state
        if state != TaskState.TASK_STATE_COMPLETED:
            known = TaskState.DESCRIPTOR.values_by_number.get(state)
            reason = known.name if known is not None else "unknown task state"
            raise RemoteReplyError(f"the task is not completed: {reason}")
        return tuple(artifact.parts for artifact in response.task.artifacts)

    @staticmethod
    def _part_text(part: Part) -> str:
        """Render text or data and refuse any other part."""
        match part.WhichOneof("content"):
            case "text":
                return part.text
            case "data":
                (value,) = get_data_parts((part,))
                if isinstance(value, dict) and value.keys() == {"result"}:
                    value = value["result"]
                if isinstance(value, str):
                    return value
                return json.dumps(value, separators=(",", ":"), ensure_ascii=False)
            case _:
                raise RemoteReplyError("a part is neither text nor data")


def create_a2a_client(capability: CompiledA2ACapability) -> AbstractAsyncContextManager[Client]:
    """Open one session against a remote agent, card fetched and checked."""
    return RemoteAgent(capability).session()


async def send_to_remote_agent(capability: CompiledA2ACapability, prompt: str) -> str:
    """Delegate one prompt to a remote agent and return its answer as text."""
    return await RemoteAgent(capability).answer(prompt)


def _matches_any(pattern: str, names: Sequence[str]) -> bool:
    """Report whether one granted pattern selects at least one advertised name."""
    return any(matches(name, (pattern,)) for name in names)
