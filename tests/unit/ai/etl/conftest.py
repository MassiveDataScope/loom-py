"""A pipeline configuration with an ``ai:`` section and one agent artifact beside it."""

from __future__ import annotations

from pathlib import Path

import pytest

from loom.core.config import ConfigContext
from tests.helpers.agent_entry_points import PipelineConfig

_AGENT = """\
spec_version: 1
name: typed
description: classifies a seller reply
instructions: classify the reply
output: {kind: type_ref, ref: "tests.unit.ai.etl._types:Reply"}
"""


@pytest.fixture
def pipeline_config(tmp_path: Path) -> PipelineConfig:
    """Build the configuration whose ``ai.engine`` is the name given, over the agent ``typed``."""
    agents = tmp_path / "agents"
    agents.mkdir()
    (agents / "typed.agent.yaml").write_text(_AGENT, encoding="utf-8")

    def build(engine: str) -> ConfigContext:
        ai = {
            "engine": engine,
            "specs": ["agents/*.agent.yaml"],
            "models": {"default": {"provider": "openai", "model": "gpt-4o"}},
        }
        return ConfigContext.from_dict({"ai": ai})

    return build
