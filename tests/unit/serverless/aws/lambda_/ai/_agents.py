"""The ``ai`` section and agent spec the Lambda AI tests share."""

from __future__ import annotations

from collections.abc import Callable
from importlib.metadata import EntryPoint
from typing import Any

from loom.composition import Project

AGENT = "triage"
AGENTS_GLOB = "agents/*.yaml"
AGENT_SPEC: dict[str, Any] = {
    "spec_version": 1,
    "name": AGENT,
    "description": "Sorts an incoming ticket into a queue.",
    "instructions": "Answer with the queue the ticket belongs to.",
    "output": {
        "kind": "json_schema",
        "schema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["answer"],
            "properties": {"answer": {"type": "string", "description": "The queue."}},
        },
    },
}
MODELS = {"default": {"provider": "fake", "model": "fake-model"}}
AI: dict[str, Any] = {"engine": "fake", "models": MODELS}
ENGINE = EntryPoint("fake", "tests.helpers.ai:CountingEngineProvider", "loom.ai.engines")
STDIO_AI: dict[str, Any] = {
    **AI,
    "mcp_servers": {"x": {"transport": "stdio", "command": "mcp-server"}},
}
HTTP_AI: dict[str, Any] = {
    **AI,
    "mcp_servers": {"x": {"transport": "http", "url": "https://mcp.example.com/mcp"}},
}

JobsProject = Callable[[str, dict[str, Any]], Project]
"""Builds a jobs function's project from its manifest package and ``ai`` section."""
