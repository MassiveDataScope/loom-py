"""Fixtures shared by the host unit tests."""

from __future__ import annotations

from typing import Any

import pytest

from loom.ai.abc import FinalEvent
from loom.ai.execution._turn import TurnCallbacks
from loom.core.identity import Identity
from loom.testing import make
from tests.helpers.ai import StubDepsFactory
from tests.unit.ai.execution.doubles import HookCommandFactory, incident_triage_plan


@pytest.fixture
def deps() -> StubDepsFactory:
    """Per-invocation dependency factory carrying only the caller identity."""
    return StubDepsFactory()


@pytest.fixture
def turn() -> TurnCallbacks:
    """One admitted run of a verified caller continuing a conversation."""
    return make(
        TurnCallbacks,
        plan=incident_triage_plan(),
        identity=make(Identity, subject="user-1", roles=("analyst",), mechanism="test"),
        interaction_id="int-1",
        conversation_id="c-42",
        invoker=None,
    )


@pytest.fixture
def hook_command(turn: TurnCallbacks) -> HookCommandFactory:
    """The command the hook of ``turn`` receives for a final event carrying an output."""

    def build(
        output: object, accepted: frozenset[str], *, messages: bytes | None = None
    ) -> dict[str, Any]:
        return turn.hook_command(make(FinalEvent, output=output, messages=messages), accepted)

    return build
