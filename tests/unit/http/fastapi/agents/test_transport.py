"""Rules both agent transports share (:mod:`loom.http.fastapi.agents.transport`).

The HTTP surface and the A2A one used to carry two copies of the terminal-error
mapping and of the heartbeat race. The copies drifted: one tested the failure
with ``type(exc) is`` and the other with ``isinstance``, so a subclass of
:class:`~loom.ai.errors.AgentRunError` kept its code over A2A and lost it over
HTTP. These tests fix the unified behaviour and the single ownership.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import loom.http.fastapi.a2a.handlers as a2a_handlers
import loom.http.fastapi.a2a.server as a2a_server
import loom.http.fastapi.agents.endpoints as endpoints_module
import loom.http.fastapi.agents.streaming as streaming_module
from loom.ai.abc import ErrorEvent
from loom.ai.errors import AgentRunErrorCode
from loom.http.fastapi.agents.transport import with_heartbeats
from tests.helpers.ai import TimeoutWithContext


class TestAgentRunErrorSubclass:
    """A subclass owns a stable code; the terminal frame must not invent one."""

    def test_keeps_the_code_when_the_failure_is_a_subclass(self) -> None:
        """``isinstance``, not an exact class match (the divergence this fixes)."""
        event = ErrorEvent.from_exception(TimeoutWithContext("sql_analytics"))

        assert event.code is AgentRunErrorCode.TOOL_TIMEOUT

    def test_degrades_to_provider_unavailable_when_the_failure_is_not_the_agents(self) -> None:
        """Anything else is the catch-all, with a fixed message."""
        event = ErrorEvent.from_exception(RuntimeError("the DSN is postgres://user:pw@host/db"))

        assert event.code is AgentRunErrorCode.PROVIDER_UNAVAILABLE

    def test_leaks_no_text_when_the_failure_is_not_the_agents(self) -> None:
        """An unexpected failure's text never reaches the caller."""
        event = ErrorEvent.from_exception(RuntimeError("the DSN is postgres://user:pw@host/db"))

        assert "postgres://" not in event.message


class TestSharedHeartbeats:
    """The heartbeat race is relayed over already-encoded frames."""

    async def test_relays_the_frames_in_order_when_there_is_no_silence(self) -> None:
        """Nothing is added to a stream that never goes quiet."""

        async def frames() -> AsyncIterator[bytes]:
            yield b"one"
            yield b"two"

        sent = [frame async for frame in with_heartbeats(frames(), heartbeat_ms=1000)]

        assert sent == [b"one", b"two"]


class TestSingleOwnership:
    """Neither surface owns the shared rules, and neither reaches into the other."""

    @staticmethod
    def _a2a_transport_source() -> str:
        """Return every module of the A2A transport package, concatenated.

        The transport is split across ``server``, ``_rpc``, ``_handlers`` and
        ``_binding``; scanning only the entry module would let a copy of a shared
        rule reappear in a sibling and pass unnoticed.
        """
        package = Path(str(a2a_server.__file__)).parent
        return "\n".join(
            module.read_text(encoding="utf-8") for module in sorted(package.glob("*.py"))
        )

    def test_the_a2a_server_does_not_import_the_http_surfaces_private_names(self) -> None:
        """A leading underscore is a boundary; the A2A module must not cross it."""
        forbidden = "from loom.http.fastapi.agents.endpoints import"

        assert forbidden not in self._a2a_transport_source()

    def test_both_transports_use_the_same_race_when_they_beat(self) -> None:
        """One heartbeat generator, not a copy per surface."""
        assert a2a_handlers.with_heartbeats is with_heartbeats

    def test_the_http_surface_uses_the_same_race_when_it_beats(self) -> None:
        """``stream_sse`` is the encoder composed with that same generator."""
        assert streaming_module.with_heartbeats is with_heartbeats

    def test_both_transports_use_the_same_period_when_they_beat(self) -> None:
        """One silence budget, so the two surfaces cannot drift apart again."""
        assert a2a_handlers.HEARTBEAT_MS is endpoints_module.HEARTBEAT_MS

    def test_the_http_surface_defines_no_terminal_failure_mapping_of_its_own(self) -> None:
        """The encoder module keeps no private copy of the failure mapping."""
        source = Path(str(streaming_module.__file__)).read_text(encoding="utf-8")

        assert "def _failure_event(" not in source

    def test_the_a2a_server_defines_no_terminal_failure_mapping_of_its_own(self) -> None:
        """Nor does the A2A one: a single definition, imported by both."""
        assert "def _failure_event(" not in self._a2a_transport_source()
