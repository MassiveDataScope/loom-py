"""Worker projects with explicit interfaces and controlled package discovery."""

from __future__ import annotations

import sys
import types
from collections.abc import Callable
from typing import Any, NamedTuple, Protocol

import pytest

import loom.celery.runtime as celery_runtime
from loom.celery.config import CeleryRuntimeConfig
from loom.celery.runner import _CeleryProcessBridge
from loom.celery.runtime import CeleryRuntime
from loom.composition import Project
from loom.core.config import ConfigContext
from loom.core.job.service import JobService
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository.registry import repository_for
from loom.core.use_case.keys import set_use_case_key
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.testing import make
from tests.helpers.aws import REGION, build_moto_client
from tests.helpers.composition import composition_project
from tests.helpers.dynamodb import MotoTable


@pytest.fixture
def bridge_runtime() -> tuple[type[CeleryRuntime], list[CeleryRuntimeConfig]]:
    settings: list[CeleryRuntimeConfig] = []

    class ObservedRuntime(CeleryRuntime):
        @staticmethod
        def _build_process_bridge(
            runtime_cfg: CeleryRuntimeConfig, jobs: JobService
        ) -> _CeleryProcessBridge:
            settings.append(runtime_cfg)
            return CeleryRuntime._build_process_bridge(runtime_cfg, jobs)

    return ObservedRuntime, settings


class WorkerProject(Protocol):
    def __call__(self, *discovered: type[Any]) -> Project: ...


class WorkerInterfaces(NamedTuple):
    project: WorkerProject
    register_repository: Callable[[], None]
    record: type[BaseModel]
    label: type[UseCase[Any, Any, Any]]
    full: type[RestInterface[Any]]
    read: type[RestInterface[Any]]
    written: type[RestInterface[Any]]


@pytest.fixture
def worker_interfaces(mocked_aws: None, monkeypatch: pytest.MonkeyPatch) -> WorkerInterfaces:
    table = MotoTable.create(build_moto_client("dynamodb"), "worker_records")
    table.client.put_item(TableName=table.name, Item={"id": {"N": "12"}, "name": {"S": "Sample"}})

    class Record(BaseModel):
        __tablename__ = "worker_records"

        id: int = ColumnField(primary_key=True)
        name: str = ColumnField(length=50)

    class Records(RestInterface[Record]):
        prefix = "/records"
        auto = True

    class RecordReads(RestInterface[Record]):
        prefix = "/records"
        auto = True
        include = ("get",)

    class Label(UseCase[Record, str]):
        read_only = True

        async def execute(self) -> str:
            return "Sample"

    set_use_case_key(Label, "record-label")

    class RecordLabels(RestInterface[str]):
        prefix = "/labels"
        routes = (make(RestRoute, use_case=Label, method="GET", path="/"),)

    def register_repository() -> None:
        repository_for(Record)(DynamoDBRepository)

    def project(*discovered: type[Any]) -> Project:
        package = "_worker_interface_scan"
        module = types.ModuleType(__name__)
        module.__dict__.update({cls.__name__: cls for cls in discovered})
        monkeypatch.setitem(sys.modules, package, module)
        return composition_project(
            ConfigContext.from_dict(
                {
                    "app": {
                        "name": "worker",
                        "packages": [package],
                        "job_service": "inline",
                        "rest": {"disable_routes": [{"method": "GET", "path": "/records/"}]},
                    },
                    "celery": {"broker_url": "memory://", "result_backend": "cache+memory://"},
                    "stores": {
                        "default": {"backend": "dynamodb", "region": REGION, "table": table.name},
                        "settings": {"cursors": {"signing": "ephemeral"}},
                    },
                }
            )
        )

    return WorkerInterfaces(
        project, register_repository, Record, Label, Records, RecordReads, RecordLabels
    )


@pytest.fixture
def start_methods(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, bool]]:
    """Record the start methods the lifecycle sets instead of changing billiard's."""
    chosen: list[tuple[str, bool]] = []
    monkeypatch.setattr(
        celery_runtime, "set_start_method", lambda method, force: chosen.append((method, force))
    )
    return chosen
