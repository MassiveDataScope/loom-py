"""The A2A surface behind the real authentication middleware and one header-named caller."""

from __future__ import annotations

import functools
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import NamedTuple

import pytest
from starlette.middleware import Middleware

from loom.ai.compiler import CompiledA2ACapability
from loom.ai.config import A2AConfig
from loom.ai.engines.pydantic_ai._a2a import RemoteSender
from loom.core.di import LoomContainer
from loom.core.execution import ExecutionScope
from loom.core.model.redaction import Dsn, Secret
from loom.core.observability.observability import Observability
from loom.http.auth.abc import Authenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.testing import make
from tests.helpers.agent_apps import (
    A2A_BASE_URL,
    A2A_PREFIX,
    A2ASurface,
    AgentAppFactory,
    AgentConfigFactory,
    AgentSurface,
    ServedAgents,
)
from tests.helpers.agents import (
    AGENT,
    RECORD_TURN_HOOK,
    ConversationRecorder,
    RecordingDepsFactory,
    scripted_plan,
)
from tests.helpers.ai import ScriptedEngine
from tests.helpers.authenticators import ROLES_HEADER, SUBJECT_HEADER, HeaderAuthenticator
from tests.helpers.lifecycle import EventCollector
from tests.integration.ai.test_capabilities import (
    ANALYST,
    CapabilityDepsFactory,
    ScriptedToolModel,
    build_engine,
)


@pytest.fixture
def agent_config(agent_config: AgentConfigFactory) -> AgentConfigFactory:
    """The ``ai:`` section of a served host, publishing the one agent over A2A."""

    return functools.partial(
        agent_config, a2a=make(A2AConfig, base_url=Dsn(A2A_BASE_URL), expose=(AGENT,))
    )


@pytest.fixture
def agent_surfaces() -> Sequence[AgentSurface]:
    """The surfaces a served app mounts: the A2A surface alone."""
    return (A2ASurface(),)


@pytest.fixture
def agent_middleware() -> Sequence[Middleware]:
    """The middleware a served app runs: authentication by :class:`HeaderAuthenticator`."""
    return (Middleware(AuthenticationMiddleware, authenticator=HeaderAuthenticator()),)


@pytest.fixture
def agent_authenticator() -> Authenticator | None:
    """The authenticator a served app hands its surfaces."""
    return HeaderAuthenticator()


@pytest.fixture
def caller_headers() -> Mapping[str, str]:
    """The headers naming the caller :class:`HeaderAuthenticator` verifies."""
    return {SUBJECT_HEADER: "a2a-caller", ROLES_HEADER: "analyst"}


@pytest.fixture
def anonymous_app(agent_app: AgentAppFactory) -> AgentAppFactory:
    """Serve apps with no authentication mounted and no authenticator configured."""
    return functools.partial(agent_app, middleware=(), authenticator=None)


class RefusalApp(NamedTuple):
    """An app factory and the run side effects a refusal must leave empty."""

    serve: Callable[[], AbstractAsyncContextManager[ServedAgents]]
    recorder: ConversationRecorder
    engine: ScriptedEngine
    observer: EventCollector


@pytest.fixture
def refusal_app(
    agent_app: AgentAppFactory,
    conversation_deps: RecordingDepsFactory,
    conversation_recorder: ConversationRecorder,
) -> RefusalApp:
    """Serve the agent with the refusal tests' prompt cap and run recorders."""
    engine = ScriptedEngine()
    observer = EventCollector()
    serve = functools.partial(
        agent_app,
        deps=conversation_deps,
        plans=(scripted_plan(AGENT, on_output=RECORD_TURN_HOOK),),
        engines={AGENT: engine},
        observability=Observability([observer]),
        max_prompt_bytes=1024,
    )
    return RefusalApp(serve, conversation_recorder, engine, observer)


@pytest.fixture
def delegation() -> Delegation:
    """The calling model and its engine, built with the selected sender."""
    pytest.importorskip("a2a.client")
    from tests.unit.ai.engines.test_a2a_capability import REMOTE_TOOL, a2a_capability

    model = ScriptedToolModel(calls=((REMOTE_TOOL, {"prompt": "hello"}),))
    return Delegation(model, a2a_capability())


@pytest.fixture
def served_grant(caller_headers: Mapping[str, str]) -> CompiledA2ACapability:
    """Grant the served agent with the subject header as its credential."""
    return make(
        CompiledA2ACapability,
        agent="market",
        url=f"{A2A_BASE_URL}{A2A_PREFIX}/{AGENT}",
        headers_ref=Secret(f"{SUBJECT_HEADER}={caller_headers[SUBJECT_HEADER]}"),
    )


class Delegation:
    """Run one delegation and observe what the model received."""

    def __init__(self, model: ScriptedToolModel, default_grant: CompiledA2ACapability) -> None:
        self.model = model
        self.default_grant = default_grant

    async def run(self, send: RemoteSender, grant: CompiledA2ACapability | None = None) -> None:
        engine = build_engine(
            capabilities=(self.default_grant if grant is None else grant,),
            model=self.model,
            container=LoomContainer(),
            deps=CapabilityDepsFactory(),
            remote_sender=send,
        )
        with ExecutionScope(ANALYST):
            await engine.run("hello", identity=ANALYST)
