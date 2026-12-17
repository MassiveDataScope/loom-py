"""Projects whose compositions read the same REST declarations, with controlled discovery."""

from __future__ import annotations

import sys
import types
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NamedTuple, Protocol, Self

import pytest
import yaml

import loom.celery.runtime as celery_runtime
from loom.celery.bootstrap import WorkerBootstrapResult, bootstrap_worker
from loom.celery.config import CeleryRuntimeConfig
from loom.celery.runner import _CeleryProcessBridge
from loom.celery.runtime import CeleryRuntime
from loom.composition import AppConfig, Application, Project
from loom.core.config import ConfigContext
from loom.core.job.service import JobService
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.keys import set_use_case_key
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.helpers.aws import OTHER_REGION, REGION, build_moto_client
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.cache import ClosingMemoryCache
from tests.helpers.composition import composition_project
from tests.helpers.dynamodb import MotoTable
from tests.helpers.jobs import BROKER
from tests.helpers.lambda_jobs import jobs_queue, jobs_trigger
from tests.helpers.package_writer import ScanPackage
from tests.unit.celery_bootstrap.doubles import (
    CachedWorkerModel,
    NoopJob,
    PingJob,
    SecondJob,
    WorkerProject,
)


@pytest.fixture
def worker_project(tmp_path: Path, scanned_package: ScanPackage) -> WorkerProject:
    """Build a worker project scanning the runtime test jobs and *modules*."""
    jobs = scanned_package(PingJob, SecondJob)

    def build(config: dict[str, Any], *modules: str) -> Project:
        return composition_project(
            ConfigContext.from_dict({"celery": BROKER, **config}),
            app=make(AppConfig, name="worker", packages=[jobs, *modules]),
            code_path=tmp_path,
            config_root=tmp_path,
        )

    return build


@pytest.fixture
def bridge_runtime() -> tuple[type[CeleryRuntime], list[CeleryRuntimeConfig]]:
    settings: list[CeleryRuntimeConfig] = []

    class ObservedBridge(_CeleryProcessBridge):
        @classmethod
        def from_config(cls, config: CeleryRuntimeConfig, jobs: JobService) -> Self:
            settings.append(config)
            return super().from_config(config, jobs)

    class ObservedRuntime(CeleryRuntime):
        _process_bridge_type = ObservedBridge

    return ObservedRuntime, settings


class WorkerInterfaceProject(Protocol):
    def __call__(self, *discovered: type[Any], disable_list: bool = ...) -> Project: ...


class WorkerInterfaces(NamedTuple):
    project: WorkerInterfaceProject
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

    def project(*discovered: type[Any], disable_list: bool = False) -> Project:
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
                        "rest": {
                            "disable_routes": [{"method": "GET", "path": "/records/"}]
                            if disable_list
                            else []
                        },
                    },
                    "celery": {"broker_url": "memory://", "result_backend": "cache+memory://"},
                    "lambda": {
                        "handler": "entry.handler",
                        "functions": {
                            "api": {"trigger": {"source": "http", "interfaces": ["RecordLabels"]}},
                            "worker": {"trigger": jobs_trigger()},
                        },
                    },
                    **jobs_queue(),
                    "stores": {
                        "default": {"backend": "dynamodb", "region": REGION, "table": table.name},
                        "settings": {"cursors": {"signing": "ephemeral"}},
                    },
                }
            )
        )

    return WorkerInterfaces(project, Record, Label, Records, RecordReads, RecordLabels)


@pytest.fixture
def start_methods(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, bool]]:
    """Record the start methods the lifecycle sets instead of changing billiard's."""
    chosen: list[tuple[str, bool]] = []
    monkeypatch.setattr(
        celery_runtime, "set_start_method", lambda method, force: chosen.append((method, force))
    )
    return chosen


class CacheBootstrap(Protocol):
    def __call__(self, sections: dict[str, Any]) -> WorkerBootstrapResult: ...


@pytest.fixture
def cache_bootstrap(tmp_path: Path, scanned_package: ScanPackage) -> CacheBootstrap:
    package = scanned_package(CachedWorkerModel, NoopJob)

    def build(sections: dict[str, Any]) -> WorkerBootstrapResult:
        config = {
            "celery": {**BROKER, "task_always_eager": True},
            "stores": {
                "default": {
                    "backend": "sqlalchemy",
                    "url": f"sqlite+aiosqlite:///{tmp_path / 'worker.db'}",
                },
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
            "app": {"name": "worker", "packages": [package]},
            **sections,
        }
        path = tmp_path / "worker.yaml"
        path.write_text(yaml.safe_dump(config), encoding="utf-8")
        return bootstrap_worker(str(path))

    return build


@pytest.fixture
def dynamodb_worker(worker_project: WorkerProject, island: FakeAwsIsland) -> Application:
    stores = {"stores": {"default": {"backend": "dynamodb", "region": OTHER_REGION, "table": "t"}}}
    return worker_project(stores).compose(CeleryRuntime(jobs=[PingJob]))


@pytest.fixture
def closing_caches() -> Iterator[list[ClosingMemoryCache]]:
    """The cache backends built during the test, each recording its closes."""
    ClosingMemoryCache.instances.clear()
    yield ClosingMemoryCache.instances
    ClosingMemoryCache.instances.clear()
