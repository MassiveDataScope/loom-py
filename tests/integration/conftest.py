from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Unpack

import pytest

from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.schema import compile_all, get_metadata, reset_registry
from loom.testing import RepositoryIntegrationHarness, build_repository_harness
from tests.helpers.persistence import open_session_manager_at
from tests.integration.fake_repo.product.category.model import Category
from tests.integration.fake_repo.product.model import PRODUCT_MODELS, Product
from tests.integration.fake_repo.product.relations import ProductCategoryLink
from tests.integration.fake_repo.product.review.model import ProductReview

if TYPE_CHECKING:
    from starlette.middleware import Middleware

    from loom.ai.abc import AgentEngine, DepsFactory
    from loom.ai.compiler import AgentPlan
    from loom.ai.config import AiConfig
    from loom.ai.execution import AgentHost, UseCaseMcpGrant
    from loom.core.di import LoomContainer
    from loom.core.identity import Identity
    from loom.core.observability.observability import Observability
    from loom.http.auth.abc import Authenticator
    from tests.helpers.agent_apps import (
        AgentAppFactory,
        AgentConfigFactory,
        AgentConfigFields,
        AgentHostFactory,
        AgentSurface,
        ServedAgents,
    )
    from tests.helpers.agents import ConversationRecorder, RecordingDepsFactory, StubMcpClient
    from tests.helpers.ai import StubDepsFactory


@pytest.fixture
async def integration_context(
    tmp_path: Path, ephemeral_cursor_codec: CursorCodec
) -> AsyncGenerator[RepositoryIntegrationHarness, None]:
    reset_registry()
    compile_all(*PRODUCT_MODELS)

    db_path = tmp_path / "integration.sqlite"
    database_url = f"sqlite+aiosqlite:///{db_path}"

    manager = open_session_manager_at(database_url)

    integration_context = build_repository_harness(
        session_manager=manager,
        cursor_codec=ephemeral_cursor_codec,
        models={
            "product": Product,
            "category": Category,
            "category_link": ProductCategoryLink,
            "review": ProductReview,
        },
        load_order=("product", "category", "category_link", "review"),
    )
    async with manager.engine.begin() as conn:
        await conn.run_sync(get_metadata().create_all)
    try:
        yield integration_context
    finally:
        async with manager.engine.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
        await manager.close()
        reset_registry()
        if db_path.exists():
            db_path.unlink()


@pytest.fixture
def identity() -> Identity:
    """Verified caller used by every agent run of a test."""
    from loom.core.identity import Identity

    return Identity(subject="user-1", roles=("analyst",), mechanism="test")


@pytest.fixture
def container() -> LoomContainer:
    """Empty application container; no test resolves anything from it."""
    from loom.core.di import LoomContainer
    from loom.core.stores.repository.registration import classify_key
    from loom.core.use_case.factory import main_repository

    return LoomContainer(classify_key=classify_key, implicit=main_repository)


@pytest.fixture
def deps() -> StubDepsFactory:
    """Per-invocation dependency factory shared by every agent host under test."""
    from tests.helpers.ai import StubDepsFactory

    return StubDepsFactory()


@pytest.fixture
def conversation_recorder(container: LoomContainer) -> ConversationRecorder:
    """Recorder the hook and loader use cases resolve from the container."""
    from tests.helpers.agents import ConversationRecorder

    recorder = ConversationRecorder()
    container.register_instance(ConversationRecorder, recorder)
    return recorder


@pytest.fixture
def conversation_deps(container: LoomContainer) -> RecordingDepsFactory:
    """Deps factory serving the hook and the loader through a real executor."""
    from tests.helpers.agents import LoadHistory, RecordingDepsFactory, RecordTurn

    return RecordingDepsFactory((RecordTurn, LoadHistory)).registered_in(container)


@pytest.fixture
def fake_engine(monkeypatch: pytest.MonkeyPatch) -> None:
    """Register the in-process engine ``ai.engine`` resolves to."""
    from loom.core.plugins import entrypoints as entrypoints_module
    from tests.helpers.agent_entry_points import ENGINE_GROUP, FakeEntryPoint, fake_entry_points

    monkeypatch.setattr(
        entrypoints_module, "entry_points", fake_entry_points(ENGINE_GROUP, (FakeEntryPoint(),))
    )


@pytest.fixture
def agent_config() -> AgentConfigFactory:
    """The ``ai:`` section of a served host: one opted-in agent and one MCP server."""
    from tests.helpers.agent_apps import AGENT, MCP_SERVER
    from tests.helpers.agents import make_endpoint, make_mcp_servers
    from tests.helpers.ai import make_ai_config

    def build(**fields: Unpack[AgentConfigFields]) -> AiConfig:
        defaults: AgentConfigFields = {
            "endpoints": {AGENT: make_endpoint()},
            "mcp_servers": make_mcp_servers(MCP_SERVER),
        }
        return make_ai_config(**(defaults | fields))

    return build


@pytest.fixture
def mcp_clients() -> Mapping[str, StubMcpClient]:
    """The stub client of every MCP server the served host may connect to."""
    from tests.helpers.agent_apps import MCP_SERVER
    from tests.helpers.agents import RecordingMcpSession, StubMcpClient

    return {MCP_SERVER: StubMcpClient(label="mcp", session=RecordingMcpSession(), log=[])}


@pytest.fixture
def use_case_grants() -> Sequence[UseCaseMcpGrant]:
    """The use cases the served host grants MCP access to: none."""
    return ()


@pytest.fixture
def agent_host(
    deps: DepsFactory,
    container: LoomContainer,
    mcp_clients: Mapping[str, StubMcpClient],
    use_case_grants: Sequence[UseCaseMcpGrant],
) -> AgentHostFactory:
    """Build hosts, not entered, over scripted engines and the stub MCP clients."""
    from loom.ai.execution import AgentHost
    from tests.helpers.agent_apps import AGENT
    from tests.helpers.agents import make_plan, mcp_client_factory
    from tests.helpers.ai import CountingEngineProvider

    default_deps = deps

    def build(
        *,
        config: AiConfig,
        plans: Sequence[AgentPlan] = (make_plan(AGENT),),
        engines: Mapping[str, AgentEngine] = MappingProxyType({}),
        deps: DepsFactory = default_deps,
    ) -> AgentHost:
        return AgentHost(
            plans=list(plans),
            config=config,
            engine_plugin=CountingEngineProvider(engines=engines),  # type: ignore[arg-type]
            deps=deps,
            container=container,
            mcp_client_factory=mcp_client_factory(mcp_clients),  # type: ignore[arg-type]
            use_case_mcp=use_case_grants,
        )

    return build


@pytest.fixture
def agent_surfaces() -> Sequence[AgentSurface]:
    """The surfaces a served app mounts: the HTTP agent surface."""
    from tests.helpers.agent_apps import AgentsSurface

    return (AgentsSurface(),)


@pytest.fixture
def agent_middleware(identity: Identity) -> Sequence[Middleware]:
    """The middleware a served app runs: one publishing :func:`identity` for every request."""
    from starlette.middleware import Middleware

    from tests.helpers.agent_apps import IdentityMiddleware

    return (Middleware(IdentityMiddleware, identity=identity),)


@pytest.fixture
def agent_authenticator() -> Authenticator | None:
    """The authenticator a served app hands its surfaces."""
    from tests.helpers.agent_apps import StubAuthenticator

    return StubAuthenticator()  # type: ignore[return-value]


@pytest.fixture
def agent_app(
    deps: DepsFactory,
    agent_host: AgentHostFactory,
    agent_config: AgentConfigFactory,
    agent_surfaces: Sequence[AgentSurface],
    agent_middleware: Sequence[Middleware],
    agent_authenticator: Authenticator | None,
) -> AgentAppFactory:
    """Serve an entered host over in-process HTTP, built from the folder's defaults."""
    import httpx
    from fastapi import FastAPI

    from loom.core.observability.observability import Observability
    from tests.helpers.agent_apps import (
        AGENT,
        SERVED_BASE_URL,
        AgentDeployment,
        ServedAgents,
    )
    from tests.helpers.agents import make_plan

    default_deps = deps
    unobserved = Observability.noop()

    @asynccontextmanager
    async def serve(
        *,
        plans: Sequence[AgentPlan] = (make_plan(AGENT),),
        engines: Mapping[str, AgentEngine] = MappingProxyType({}),
        deps: DepsFactory = default_deps,
        surfaces: Sequence[AgentSurface] = agent_surfaces,
        middleware: Sequence[Middleware] = agent_middleware,
        authenticator: Authenticator | None = agent_authenticator,
        observability: Observability = unobserved,
        **fields: Unpack[AgentConfigFields],
    ) -> AsyncIterator[ServedAgents]:
        config = agent_config(**fields)
        host = agent_host(config=config, plans=plans, engines=engines, deps=deps)
        async with host:
            app = FastAPI(middleware=list(middleware))
            deployment = AgentDeployment(host, config, plans, authenticator, observability)
            for surface in surfaces:
                surface.mount(app, deployment)
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url=SERVED_BASE_URL) as client:
                yield ServedAgents(app, client)

    return serve
