"""Doubles shared by the host unit tests."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

import msgspec

from loom.ai.compiler import AgentPlan, CompiledInstruction, CompiledOutput
from loom.ai.declarative import PolicySpec
from loom.ai.inference import InferenceTarget
from loom.core.model import msgspec_type
from loom.core.use_case.invoker import EntityInvoker


class AcmeDefaultedState(msgspec.Struct, forbid_unknown_fields=True):
    """A state shape whose every field carries a declared default."""

    brand: str = ""
    km: int = 0


class AcmeRequiredState(msgspec.Struct, forbid_unknown_fields=True):
    """A state shape with one field carrying no declared default."""

    brand: str


def incident_triage_plan() -> AgentPlan:
    """One compiled plan shared by the hook and loader command tests."""
    return AgentPlan(
        name="incident-triage",
        description="test agent",
        instructions=(CompiledInstruction(text="answer"),),
        spec_version=1,
        inference=InferenceTarget(provider="fake", model="fake-model"),
        output=CompiledOutput(schema={"type": "object"}, loom_type=msgspec_type(dict)),
        capabilities=(),
        policies=PolicySpec(),
        metadata={},
    )


@dataclass
class GatedInvoker:
    """Application invoker whose every call waits on *gate*, recording how the call ended.

    Attributes:
        gate: Set to let a waiting call complete.
        entered: Set when a call starts.
        completed: Calls that returned.
        cancelled_at: Loop time at which a call observed its cancellation;
            minus infinity while none has.
    """

    gate: asyncio.Event = field(default_factory=asyncio.Event)
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    completed: int = 0
    cancelled_at: float = float("-inf")

    async def invoke(
        self,
        use_case: type[Any],
        *,
        params: dict[str, Any] | None = None,
        payload: dict[str, Any] | None = None,
    ) -> object:
        """Wait on *gate*, then count the call as completed."""
        self.entered.set()
        try:
            await self.gate.wait()
        except asyncio.CancelledError:
            self.cancelled_at = asyncio.get_running_loop().time()
            raise
        self.completed += 1
        return payload

    async def invoke_name(
        self,
        key: str,
        *,
        params: dict[str, Any] | None = None,
        payload: dict[str, Any] | None = None,
    ) -> object:
        """Refuse: a run invokes its use cases by type."""
        raise NotImplementedError(key)

    def entity(self, model: type[Any]) -> EntityInvoker:
        """Refuse: a run never invokes an entity."""
        raise NotImplementedError(model.__name__)
