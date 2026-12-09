"""The A2A surface behind the real authentication middleware and one bearer token."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Unpack

import pytest
from starlette.middleware import Middleware

from loom.ai.config import A2AConfig, AiConfig
from loom.core.model.redaction import Dsn
from loom.http.auth.abc import Authenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from tests.helpers.agent_apps import (
    A2A_BASE_URL,
    AGENT,
    A2ASurface,
    AgentConfigFactory,
    AgentConfigFields,
    AgentSurface,
    AuthenticationExcluding,
    HeaderAuthenticator,
)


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
def authentication_excluding() -> AuthenticationExcluding:
    """Build the authentication middleware over :class:`HeaderAuthenticator`."""

    def build(*excluded: str) -> Sequence[Middleware]:
        return (
            Middleware(
                AuthenticationMiddleware,
                authenticator=HeaderAuthenticator(),
                exclude_paths=excluded,
            ),
        )

    return build


@pytest.fixture
def agent_middleware(authentication_excluding: AuthenticationExcluding) -> Sequence[Middleware]:
    """The middleware a served app runs: authentication excluding nothing."""
    return authentication_excluding()


@pytest.fixture
def agent_authenticator() -> Authenticator | None:
    """The authenticator a served app hands its surfaces."""
    return HeaderAuthenticator()  # type: ignore[return-value]
