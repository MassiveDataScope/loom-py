"""The in-process engine the AI composition tests install, and the agents they write.

A root given :data:`FAKE_ENGINE` among its ``installed`` resolves ``ai.engine:``
:data:`ENGINE_NAME` the way it resolves any engine.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from importlib.metadata import EntryPoint
from typing import TYPE_CHECKING, Any, Protocol

from loom.ai.errors import AgentCompilationIssue
from loom.core.config import ConfigContext
from loom.core.plugins.entrypoints import InstalledEntryPoints
from tests.helpers.installed import LoadedEntryPoint, environment_entry_points

if TYPE_CHECKING:
    from fastapi import FastAPI

ENGINE_NAME = "aigate-fake"
ENGINE_GROUP = "loom.ai.engines"
FAKE_ENGINE = EntryPoint(ENGINE_NAME, "tests.helpers.ai:CountingEngineProvider", ENGINE_GROUP)


def installed_with_engine(name: str, plugin: object) -> InstalledEntryPoints:
    """The session's entry points, with *plugin* as the engine registered under *name*."""
    return environment_entry_points().with_entries(LoadedEntryPoint(name, ENGINE_GROUP, plugin))


ANSWER_SPEC: Mapping[str, Any] = {
    "spec_version": 1,
    "description": "Answers plain product questions and returns a short summary.",
    "instructions": "Answer the user question using only the conversation.",
    "output": {
        "kind": "json_schema",
        "schema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["answer"],
            "properties": {"answer": {"type": "string", "description": "Short answer."}},
        },
    },
}
"""Every field of an agent spec but its name: one artifact answering in plain JSON."""


CreateAiApp = Callable[[str], "FastAPI"]
"""Builds the FastAPI application of the configuration at a path, served by :data:`FAKE_ENGINE`."""

PipelineConfig = Callable[[str], ConfigContext]
"""Builds a pipeline configuration whose ``ai.engine`` is the name given."""


class AiProjectWriter(Protocol):
    """Writes a project served by the in-process engine, with its agent specs."""

    def __call__(
        self,
        agents: Mapping[str, Mapping[str, Any]],
        *,
        rest: dict[str, Any] | None = None,
        sql: dict[str, Any] | None = None,
        observability: dict[str, Any] | None = None,
        **ai: Any,
    ) -> str:
        """Write one spec per agent and a config; return its path.

        Each spec is :data:`ANSWER_SPEC` named after its agent, with the
        agent's own fields on top. The config's ``ai:`` section adds *ai*;
        its ``app.rest``, ``sql`` and ``observability`` sections are *rest*,
        *sql* and *observability*.
        """
        ...


class JwtRestSection(Protocol):
    """Builds an ``app.rest`` section verifying HS256 tokens with a written secret."""

    def __call__(self, **jwt: Any) -> dict[str, Any]:
        """Return the section whose ``auth.jwt`` adds *jwt*."""
        ...


class StartIssues(Protocol):
    """Starts a project with one granting agent and returns why start-up failed."""

    def __call__(self, capability: Mapping[str, Any], **ai: Any) -> Sequence[AgentCompilationIssue]:
        """Grant *capability* to one agent, enter the app's lifespan and return its issues."""
        ...
