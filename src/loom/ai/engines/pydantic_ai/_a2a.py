"""Outbound A2A transport: this agent calling a remote one.

Two entry points, one connection recipe, both served by the
:mod:`~loom.ai.engines.pydantic_ai.extras.a2a` island, the one module of the
engine that imports the ``a2a-sdk``:

* :func:`create_a2a_client` is the :data:`~loom.ai.execution.A2AClientFactory`
  the host opens at start-up. Entering it fetches the remote card, applies
  the grant's skill filter to it and hands back a usable session, so an
  unreachable or mismatched agent fails start-up as ``A2A_AGENT_UNREACHABLE``
  instead of surfacing on the first delegation.
* :func:`send_to_remote_agent` performs one delegation.

This module loads the island when a grant names it — :func:`require_a2a_sdk`
at build, the two entry points at call — so a deployment that declares no
``a2a`` grant never imports the SDK, and one that does fails start-up naming
the ``ai-a2a`` extra when it is missing.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING, Protocol, cast

from loom.ai.compiler import CompiledA2ACapability
from loom.ai.registry import require_provider_sdk
from loom.core.log_names import LogField

if TYPE_CHECKING:
    from a2a.client import Client

_ISLAND = "loom.ai.engines.pydantic_ai.extras.a2a"
_EXTRA = "ai-a2a"


RemoteSender = Callable[[CompiledA2ACapability, str], Awaitable[str]]
"""Send one prompt for a grant, returning its answer or raising a remote error."""


class RemoteReplyError(Exception):
    """The remote answered but supplied no usable reply.

    The message is a Loom-authored reason and contains no reply bytes.
    """


class RemoteTransportError(Exception):
    """The card, connection or protocol failed.

    Args:
        error_type: Qualified type name of the failure.
        http_status: HTTP response status, when the failure has one.
    """

    def __init__(self, error_type: str, http_status: int | None = None) -> None:
        super().__init__(error_type if http_status is None else f"{error_type} ({http_status})")
        self.error_type = error_type
        self.http_status = http_status

    def fields(self) -> dict[str, object]:
        """Return the failure type and any HTTP status for a log record."""
        fields: dict[str, object] = {LogField.ERROR_TYPE: self.error_type}
        if self.http_status is not None:
            fields[LogField.HTTP_RESPONSE_STATUS_CODE] = self.http_status
        return fields


class _A2ASdk(Protocol):
    """The two names the A2A island publishes."""

    def create_a2a_client(
        self, capability: CompiledA2ACapability
    ) -> AbstractAsyncContextManager[Client]: ...

    async def send_to_remote_agent(self, capability: CompiledA2ACapability, prompt: str) -> str: ...


def _sdk() -> _A2ASdk:
    """Load the island; the cast records the contract every island keeps."""
    return cast(_A2ASdk, require_provider_sdk("a2a", _ISLAND, _EXTRA))


def require_a2a_sdk() -> None:
    """Fail the build when the ``ai-a2a`` extra is not installed.

    Raises:
        AgentCompilationError: With ``PROVIDER_NOT_INSTALLED`` naming the
            extra when the island cannot be imported.
    """
    _sdk()


def create_a2a_client(capability: CompiledA2ACapability) -> AbstractAsyncContextManager[Client]:
    """Open one session against a remote agent, card fetched and checked.

    Satisfies :data:`~loom.ai.execution.A2AClientFactory`. See the island's
    ``create_a2a_client`` for what entering the context does and raises.

    Example::

        host = AgentHost(..., a2a_client_factory=create_a2a_client)
    """
    return _sdk().create_a2a_client(capability)


async def send_to_remote_agent(capability: CompiledA2ACapability, prompt: str) -> str:
    """Delegate one prompt and return the remote agent's answer as a tool value.

    Raises:
        RemoteReplyError: The remote supplied no usable answer.
        RemoteTransportError: The card, connection or protocol failed.
    """
    return await _sdk().send_to_remote_agent(capability, prompt)
