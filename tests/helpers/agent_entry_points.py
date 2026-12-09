"""The in-process engine the AI composition tests install, and the app they serve.

The ``fake_engine`` fixture installs :data:`ENGINE_NAME` as a real distribution's
entry point, so ``create_app`` resolves it the way it resolves any engine.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol

APP_MODULE = "loom_aigate_fixture_app"
ENGINE_NAME = "aigate-fake"
ENGINE_GROUP = "loom.ai.engines"

APP_SOURCE = '''\
"""Minimal discoverable app used by the agent auth-gate tests."""

from __future__ import annotations

from typing import Any

from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute


class AiGateRecord(BaseModel):
    __tablename__ = "aigate_records_fixture"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


class AiGatePingUseCase(UseCase[AiGateRecord, str]):
    async def execute(self, **kwargs: Any) -> str:
        return "pong"


class AiGatePingInterface(RestInterface[str]):
    prefix = "/aigate-ping"
    routes = (RestRoute(use_case=AiGatePingUseCase, method="GET", path="/"),)
'''


class AiProjectWriter(Protocol):
    """Writes a project served by the in-process engine, with its agent specs."""

    def __call__(self, agents: Mapping[str, Mapping[str, Any]], **ai: Any) -> str:
        """Write each spec of *agents* and a config whose ``ai:`` adds *ai*; return its path."""
        ...
