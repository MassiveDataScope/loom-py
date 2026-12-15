"""Verify the optional AI dependency error from the AI loader and a declared marker."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

_SRC = Path(__file__).resolve().parents[3] / "src"

_LOADER_WITHOUT_ANYIO = """
import sys

import pytest

sys.modules["anyio"] = None

from loom.composition.ai_loader import ai_island
from loom.core.plugins.optional import MissingExtraError

with pytest.raises(MissingExtraError, match="ai-pydantic"):
    ai_island()
"""

_MARKER_WITHOUT_ANYIO = """
import sys

import pytest

sys.modules["anyio"] = None

from loom.composition._ai import MarkerDeclarations
from loom.core.di import LoomContainer
from loom.core.di.graph import ClassNode
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.plugins.optional import MissingExtraError
from loom.core.use_case import Agent, UseCase
from loom.core.use_case.registry import UseCaseRegistry


class DeclaresAgent(UseCase[object, object]):
    async def execute(self, agent: object = Agent("review")) -> object:
        return agent


compiler = UseCaseCompiler()
compiler.compile(DeclaresAgent)
analysis = LoomContainer().graph.analyse([ClassNode(DeclaresAgent)], ())
registry = UseCaseRegistry.build([DeclaresAgent])
declared = MarkerDeclarations.from_analysis(analysis, compiler, registry)

with pytest.raises(MissingExtraError, match="ai-pydantic"):
    declared.verify({})
"""


class TestAiLoader:
    @pytest.mark.parametrize(
        "script",
        [_LOADER_WITHOUT_ANYIO, _MARKER_WITHOUT_ANYIO],
        ids=["ai-section", "declared-marker"],
    )
    def test_without_anyio_the_ai_extra_is_named(self, script: str) -> None:
        result = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": str(_SRC)},
        )

        assert result.returncode == 0, result.stderr
