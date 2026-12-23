"""``state`` decoded once against the agent's declared shape (T304, T305, FR-008).

:meth:`AgentRunRequest.decoded_state` is where the ``/run`` and ``/stream``
body's raw ``state`` bytes are parsed, exactly once, against one agent's
declared shape. The shared request decoder stops at the field without parsing
it, so the bytes here may be invalid JSON: exactly what the decode must refuse.
"""

from __future__ import annotations

import msgspec
import pytest

from loom.ai.abc import StateShape
from loom.http.fastapi._agents.endpoints import AgentRunRequest
from loom.http.fastapi._agents.transport import TransportError
from loom.testing import make
from tests.helpers.agents import OPEN_STATE_SHAPE, SCHEMA_STATE_SHAPE

_AGENT = "appraiser"


class TestNoStateGiven:
    @pytest.mark.parametrize("raw", [b"", b"null"], ids=["omitted", "null"])
    @pytest.mark.parametrize("shape", [SCHEMA_STATE_SHAPE, None], ids=["declared", "undeclared"])
    def test_decodes_to_none_whatever_the_shape(self, raw: bytes, shape: StateShape | None) -> None:
        """The request cannot tell an omitted field from an explicit ``null``."""
        request = make(AgentRunRequest, prompt="p", state=msgspec.Raw(raw))

        assert request.decoded_state(_AGENT, shape) is None


class TestStateAgainstASchemaShape:
    """A declared schema shape behaves the same whatever library declares it."""

    def test_decodes_and_normalises_the_declared_defaults(self, schema_shape: StateShape) -> None:
        """FR-009, AC-011: the omitted ``km`` reaches the mapping as its declared default."""
        request = make(AgentRunRequest, prompt="p", state=msgspec.Raw(b'{"brand": "civic"}'))

        assert request.decoded_state(_AGENT, schema_shape) == {"brand": "civic", "km": 0}

    @pytest.mark.parametrize(
        "raw",
        [b"not json", b'{"brand": "civic", "extra": 1}', b"{}"],
        ids=["malformed", "undeclared-field", "missing-required-field"],
    )
    def test_refuses_a_state_that_does_not_fit_with_422(
        self, schema_shape: StateShape, raw: bytes
    ) -> None:
        """An unknown field is refused, not dropped (FR-017), and never reaches a provider."""
        request = make(AgentRunRequest, prompt="p", state=msgspec.Raw(raw))

        with pytest.raises(TransportError) as refusal:
            request.decoded_state(_AGENT, schema_shape)

        assert (refusal.value.status_code, refusal.value.code) == (422, "INVALID_STATE")


class TestStateAgainstTheOpenShape:
    def test_decodes_a_plain_mapping_with_no_defaults_to_apply(self) -> None:
        request = make(AgentRunRequest, prompt="p", state=msgspec.Raw(b'{"anything": "goes"}'))

        assert request.decoded_state(_AGENT, OPEN_STATE_SHAPE) == {"anything": "goes"}

    def test_refuses_malformed_bytes_with_422(self) -> None:
        request = make(AgentRunRequest, prompt="p", state=msgspec.Raw(b"not json"))

        with pytest.raises(TransportError) as refusal:
            request.decoded_state(_AGENT, OPEN_STATE_SHAPE)

        assert (refusal.value.status_code, refusal.value.code) == (422, "INVALID_STATE")


class TestStateAgainstNoDeclaredShape:
    def test_refuses_with_422_naming_the_agent(self) -> None:
        request = make(AgentRunRequest, prompt="p", state=msgspec.Raw(b'{"brand": "civic"}'))

        with pytest.raises(TransportError, match="agent 'appraiser' declares no state") as refusal:
            request.decoded_state(_AGENT, None)

        assert (refusal.value.status_code, refusal.value.code) == (422, "STATE_NOT_DECLARED")
