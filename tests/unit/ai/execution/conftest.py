"""Fixtures shared by the host unit tests."""

from __future__ import annotations

import pytest

from tests.helpers.ai import StubDepsFactory


@pytest.fixture
def deps() -> StubDepsFactory:
    """Per-invocation dependency factory carrying only the caller identity."""
    return StubDepsFactory()
