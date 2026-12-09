"""Fake ``entry_points()`` and the in-process engine the AI composition tests install.

``create_app`` resolves both the AI engine provider and the persistence
backend through ``loom.core.plugins.entrypoints.load_entry_point``. A test
that fakes ``entry_points()`` to install an in-process engine must not blind
the persistence lookup: every group other than the one under test has to keep
resolving against the real, installed distributions.
"""

from __future__ import annotations

from collections.abc import Sequence
from importlib.metadata import entry_points

from tests.helpers.ai import CountingEngineProvider


def fake_entry_points(own_group: str, own_entries: Sequence[object]) -> type:
    """Build an ``entry_points()`` replacement scoped to one fake group.

    Args:
        own_group: Entry-point group the caller fakes.
        own_entries: Fake entry points returned for ``own_group``.

    Returns:
        A class assignable to ``entrypoints_module.entry_points``. Calling it
        (as the loader does) returns an object whose ``select(group=...)``
        answers ``own_group`` with ``own_entries`` and delegates every other
        group to the real ``importlib.metadata.entry_points()``.
    """

    class _FakeEntryPoints:
        def select(self, *, group: str) -> Sequence[object]:
            if group == own_group:
                return own_entries
            return tuple(entry_points().select(group=group))

    return _FakeEntryPoints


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


class FakeDist:
    """Minimal stand-in for ``importlib.metadata.Distribution``."""

    def __init__(self, name: str) -> None:
        self.name = name


class FakeEntryPoint:
    """Entry point resolving the fake engine provider of these tests."""

    def __init__(self) -> None:
        self.name = ENGINE_NAME
        self.group = ENGINE_GROUP
        self.dist = FakeDist("loom-aigate-tests")

    def load(self) -> object:
        """Return the provider class the registry instantiates."""
        return CountingEngineProvider
