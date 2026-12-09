"""A worker serves repositories for the models it declares, and refuses at start-up otherwise.

A job or use case that reads a model the worker never discovered fails
``bootstrap_worker`` with :class:`~loom.core.use_case.errors.UnservedModelError`
(raised by ``factory.verify``, as in the API) instead of failing its first
task. Declared, the model is served in full, cursor pagination included.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast

import pytest
import yaml
from celery.signals import worker_init, worker_shutdown

from loom.celery.bootstrap import bootstrap_worker
from loom.core.command import Command
from loom.core.discovery.base import AppComponents
from loom.core.discovery.scanner import PackageScanner
from loom.core.job.envelope import JobEnvelope
from loom.core.job.job import Job
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository.query import CursorResult, PaginationMode, QuerySpec
from loom.core.use_case.errors import UnservedModelError, UseCaseErrorCode
from loom.core.use_case.invoker import ApplicationInvoker
from loom.core.use_case.markers import LoadById
from loom.core.use_case.use_case import UseCase
from loom.stores.sqlalchemy.schema import reset_registry
from loom.testing import make
from tests.helpers.celery import WorkerDouble, isolated_signals


class _Order(BaseModel):
    __tablename__ = "worker_models_orders"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    label: str = ColumnField(length=40)


class _CreateOrder(Command, frozen=True):
    label: str


class _LoadOrderJob(Job[str]):
    async def execute(self, order_id: int, order: _Order = LoadById(_Order, by="order_id")) -> str:
        return order.label


class _CountOrders(UseCase[_Order, int]):
    async def execute(self) -> int:
        return 0


class _PageThroughOrders(UseCase[_Order, list[list[str]]]):
    """Create three orders, then read them back two at a time by cursor."""

    async def execute(self) -> list[list[str]]:
        for label in ("a", "b", "c"):
            await self.main_repo.create(_CreateOrder(label=label))
        pages: list[list[str]] = []
        cursor: str | None = None
        while True:
            query = make(QuerySpec, pagination=PaginationMode.CURSOR, limit=2, cursor=cursor)
            page = cast(CursorResult[_Order], await self.main_repo.list_with_query(query))
            pages.append([order.label for order in page.items])
            if not page.has_next:
                return pages
            cursor = page.next_cursor


class _PageThroughOrdersJob(Job[list[list[str]]]):
    def __init__(self, app: ApplicationInvoker) -> None:
        self._app = app

    async def execute(self) -> list[list[str]]:
        return list(await self._app.invoke(_PageThroughOrders))


_isolated_signals = isolated_signals(worker_init, worker_shutdown)

_WITH_MODELS = "acme_worker_models"
_JOB_WITHOUT_MODEL = "acme_job_without_model"
_USE_CASE_WITHOUT_MODEL = "acme_use_case_without_model"


@pytest.fixture(autouse=True)
def _reset_registry(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    by_package = {
        _WITH_MODELS: AppComponents(
            models=(_Order,),
            use_cases=(_CountOrders, _PageThroughOrders),
            jobs=(_LoadOrderJob, _PageThroughOrdersJob),
        ),
        _JOB_WITHOUT_MODEL: AppComponents(models=(), use_cases=(), jobs=(_LoadOrderJob,)),
        _USE_CASE_WITHOUT_MODEL: AppComponents(models=(), use_cases=(_CountOrders,)),
    }
    monkeypatch.setattr(
        PackageScanner, "discover", lambda self, agents=None: by_package[self._packages[0]]
    )
    yield
    reset_registry()


def _config(tmp_path: Path, package: str) -> str:
    document: dict[str, Any] = {
        "app": {"name": "worker", "packages": [package]},
        "celery": {
            "broker_url": "memory://",
            "result_backend": "cache+memory://",
            "task_always_eager": True,
        },
        "stores": {
            "default": {
                "backend": "sqlalchemy",
                "url": f"sqlite+aiosqlite:///{tmp_path / 'worker.db'}",
            },
            "settings": {"cursors": {"signing": "ephemeral"}},
        },
    }
    path = tmp_path / "worker.yaml"
    path.write_text(yaml.safe_dump(document))
    return str(path)


class TestWorkerModels:
    def test_a_job_loading_an_undeclared_model_fails_the_start_up(self, tmp_path: Path) -> None:
        config = _config(tmp_path, _JOB_WITHOUT_MODEL)
        with pytest.raises(UnservedModelError) as caught:
            bootstrap_worker(config, jobs=[_LoadOrderJob], environment="test")

        issue = caught.value.issue
        assert issue.code is UseCaseErrorCode.UNSERVED_MODEL
        assert (issue.component, issue.field) == ("_LoadOrderJob", "order")
        assert caught.value.model is _Order
        assert "app.packages" in issue.message

    def test_a_main_repository_over_an_undeclared_model_fails_the_start_up(
        self, tmp_path: Path
    ) -> None:
        config = _config(tmp_path, _USE_CASE_WITHOUT_MODEL)
        with pytest.raises(UnservedModelError) as caught:
            bootstrap_worker(config, environment="test")

        issue = caught.value.issue
        assert issue.code is UseCaseErrorCode.UNSERVED_MODEL
        assert (issue.component, issue.field) == ("_CountOrders", "main_repo")
        assert caught.value.model is _Order

    def test_a_declared_model_serves_cursor_pagination_to_a_job(self, tmp_path: Path) -> None:
        result = bootstrap_worker(_config(tmp_path, _WITH_MODELS), environment="test")
        task = result.celery_app.tasks[JobEnvelope.wire_name_for(_PageThroughOrdersJob)]

        worker_init.send(sender=WorkerDouble())
        try:
            pages = task.apply().get()
        finally:
            worker_shutdown.send(sender=None)

        assert pages == [["a", "b"], ["c"]]
