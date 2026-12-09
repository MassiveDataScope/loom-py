"""Models and repository doubles for use-case factory tests."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any, Protocol

from loom.core.di.container import LoomContainer
from loom.core.di.introspection import SignatureReader
from loom.core.model import LoomStruct
from loom.testing import make


class AcmeProduct(LoomStruct):
    id: int
    name: str


class TaskView(LoomStruct):
    task_id: str
    state: str


class TaskViewRepo(Protocol):
    async def get_by_id(self, obj_id: Any, profile: str = "default") -> TaskView | None: ...


class FakeProductRepo:
    async def get_by_id(self, obj_id: Any, profile: str = "default") -> AcmeProduct | None:
        _ = profile
        return await asyncio.sleep(0, result=make(AcmeProduct, id=int(obj_id), name="p"))

    async def list_paginated(self, *args: Any, **kwargs: Any) -> Any:
        return await asyncio.sleep(0, result=None)

    async def create(self, data: LoomStruct) -> AcmeProduct:
        return await asyncio.sleep(0, result=make(AcmeProduct, id=1, name="p"))

    async def update(self, obj_id: Any, data: LoomStruct) -> AcmeProduct | None:
        return await asyncio.sleep(0, result=make(AcmeProduct, id=int(obj_id), name="p"))

    async def delete(self, obj_id: Any) -> bool:
        return await asyncio.sleep(0, result=True)


class FakeTaskViewRepo:
    async def get_by_id(self, obj_id: Any, profile: str = "default") -> TaskView | None:
        _ = profile
        return await asyncio.sleep(0, result=make(TaskView, task_id=str(obj_id), state="done"))


class AcmeItem(LoomStruct):
    id: int


class AcmeItemRepo:
    pass


class RecordingPlanCache(dict[type[Any], Callable[[], Any]]):
    """Record the compiler's lookups while retaining ordinary cache behavior."""

    def __init__(self) -> None:
        super().__init__()
        self.lookups: list[type[Any]] = []

    def get(self, key: type[Any], default: Any = None) -> Any:
        self.lookups.append(key)
        return super().get(key, default)


class RecordingPlanContainer(LoomContainer):
    """Supply an observable plan cache to the regular container and compiler."""

    def _install_reader(self, reader: SignatureReader) -> None:
        self.plan_cache = RecordingPlanCache()
        self._plans = self.plan_cache
        super()._install_reader(reader)
