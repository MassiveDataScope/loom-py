"""Jobs scanned by the Celery runtime composition tests."""

from __future__ import annotations

from typing import Any, Protocol

from loom.composition import Project
from loom.core.cache import cached
from loom.core.job.job import Job
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository import repository_for
from loom.core.use_case.use_case import UseCase
from loom.stores.sqlalchemy import SQLAlchemyRepository


class WorkerProject(Protocol):
    def __call__(self, config: dict[str, Any], *modules: str) -> Project: ...


class PingJob(Job[int]):
    __input_queue__ = "default"

    def execute(self) -> int:
        return 1


class SecondJob(Job[int]):
    __input_queue__ = "default"

    def execute(self) -> int:
        return 2


class LookupUseCase(UseCase[object, object]):
    async def execute(self) -> object:
        return None


class NoopJob(Job[None]):
    __input_queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def execute(self) -> None:
        return None


class CachedWorkerModel(BaseModel):
    __tablename__ = "cached_worker_model_bootstrap_test"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=120)


@cached
@repository_for(CachedWorkerModel)
class CachedWorkerRepository(SQLAlchemyRepository[CachedWorkerModel, int]):
    """Marked repository the worker must serve wrapped when ``cache:`` is present."""
