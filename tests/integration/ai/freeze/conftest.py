"""Fixtures shared by the freeze suites."""

import pytest

pytest.importorskip("mcp", reason="mcp is not installed: uv sync --group mcp-tests")

from mcp.client import streamable_http  # noqa: E402

_DEFERRED_RECONNECT_MS = 600_000


@pytest.fixture
def stream_reconnect_deferred(monkeypatch: pytest.MonkeyPatch) -> None:
    """Defers the mcp client's reopening of a cut event stream past the end of the test.

    In the handshake era an eviction cuts the session's GET event stream, and the
    client reopens it after ``DEFAULT_RECONNECTION_DELAY_MS`` (1 s) of loop time:
    a background connect that lands inside the invocation whenever the invocation
    runs longer than that. Deferred, the invocation's count is its own, however
    long it runs; the reopening itself, after the real delay, is
    ``test_the_legacy_event_stream_cut_by_the_eviction_reopens_off_the_call_path``.
    """
    monkeypatch.setattr(streamable_http, "DEFAULT_RECONNECTION_DELAY_MS", _DEFERRED_RECONNECT_MS)
