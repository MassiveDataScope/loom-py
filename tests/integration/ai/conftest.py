"""Fixtures of the agent runtime tests; their fakes live in :mod:`tests.helpers.agents`."""

from __future__ import annotations

import pytest

from loom.core.engine.compilable import Compilable
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity
from loom.testing import make
from tests.helpers.agents import MarkerExecutor


@pytest.fixture
def lifecycle_log() -> list[str]:
    """Shared open/close log every stub MCP client appends to."""
    return []


@pytest.fixture
def caller() -> Identity:
    """Verified caller every run in this module executes as."""
    return make(Identity, subject="clerk-1", roles=("clerk",), mechanism="test")


@pytest.fixture
def marker_executor() -> MarkerExecutor:
    """Compile the use cases a marker test invokes and build the real executor over them."""

    def build(*use_cases: type[Compilable]) -> tuple[UseCaseCompiler, UseCaseExecutor]:
        compiler = UseCaseCompiler()
        for use_case in use_cases:
            compiler.compile(use_case)
        return compiler, UseCaseExecutor(compiler)

    return build
