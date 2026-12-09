"""The A2A surface behind the real authentication middleware and one header-named caller."""

from __future__ import annotations

import functools
from collections.abc import Mapping, Sequence
from typing import Unpack

import pytest
from starlette.middleware import Middleware

from loom.ai.config import A2AConfig, AiConfig
from loom.core.model.redaction import Dsn
from loom.http.auth.abc import Authenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.auth.exclusions import AuthExclusions
from tests.helpers.agent_apps import (
    A2A_BASE_URL,
    A2A_PREFIX,
    A2ASurface,
    AgentAppFactory,
    AgentConfigFactory,
    AgentConfigFields,
    AgentSurface,
)
from tests.helpers.agents import AGENT
from tests.helpers.authenticators import ROLES_HEADER, SUBJECT_HEADER, HeaderAuthenticator


@pytest.fixture
def agent_config(agent_config: AgentConfigFactory) -> AgentConfigFactory:
    """The ``ai:`` section of a served host, publishing the one agent over A2A."""

    def build(**fields: Unpack[AgentConfigFields]) -> AiConfig:
        defaults: AgentConfigFields = {
            "a2a": A2AConfig(base_url=Dsn(A2A_BASE_URL), expose=(AGENT,))
        }
        return agent_config(**(defaults | fields))

    return build


@pytest.fixture
def agent_surfaces() -> Sequence[AgentSurface]:
    """The surfaces a served app mounts: the A2A surface alone."""
    return (A2ASurface(),)


@pytest.fixture
def excluded_paths() -> tuple[str, ...]:
    """The operator's ``exclude_paths``: none; a test parametrizes its own."""
    return ()


@pytest.fixture
def agent_exclusions(excluded_paths: tuple[str, ...]) -> AuthExclusions:
    """The paths a served app serves without credentials: :func:`excluded_paths` as written."""
    return AuthExclusions(excluded_paths)


@pytest.fixture
def agent_middleware(agent_exclusions: AuthExclusions) -> Sequence[Middleware]:
    """The middleware a served app runs: authentication given :func:`agent_exclusions`."""
    return (
        Middleware(
            AuthenticationMiddleware,
            authenticator=HeaderAuthenticator(),
            exclude_paths=agent_exclusions,
        ),
    )


@pytest.fixture
def copied_list_middleware() -> Sequence[Middleware]:
    """Authentication given its own list opening an invocation path, not the app's exclusions."""
    return (
        Middleware(
            AuthenticationMiddleware,
            authenticator=HeaderAuthenticator(),
            exclude_paths=AuthExclusions((f"{A2A_PREFIX}/{AGENT}",)),
        ),
    )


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
