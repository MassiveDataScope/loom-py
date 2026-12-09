"""Fixtures of the agent runtime tests; their fakes live in :mod:`tests.helpers.agents`."""

from __future__ import annotations

import pytest

from loom.core.identity import Identity


@pytest.fixture
def lifecycle_log() -> list[str]:
    """Shared open/close log every stub MCP client appends to."""
    return []


@pytest.fixture
def caller() -> Identity:
    """Verified caller every run in this module executes as."""
    return Identity(subject="clerk-1", roles=("clerk",), mechanism="test")
