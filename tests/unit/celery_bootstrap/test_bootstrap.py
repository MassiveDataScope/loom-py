"""Unit tests for loom.celery.bootstrap (Piece 8)."""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Callable
from operator import attrgetter
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest
from celery.signals import worker_init

import loom.celery.bootstrap as boot
import loom.celery.runtime as adapter
from loom.celery.bootstrap import WorkerBootstrapResult
from loom.celery.config import CeleryRuntimeConfig
from loom.celery.constants import TASK_CALLBACK_ERROR_PREFIX, TASK_CALLBACK_PREFIX
from loom.composition import Project, Runtime
from loom.core.bootstrap import BootstrapError
from loom.core.discovery.base import AppComponents, DiscoveryEvent, DuplicateJobName
from loom.core.errors import InvalidUse
from loom.core.job.envelope import JobEnvelope
from loom.core.job.job import Job
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.invoker import ApplicationInvoker
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from tests.helpers.package_writer import ScanPackage
from tests.unit.celery_bootstrap.conftest import WorkerInterfaces

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class _SyncJob(Job[int]):
    __input_queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def execute(self, value: int = 0) -> int:
        return value * 2


class _DiscoveredModel(BaseModel):
    __tablename__ = "discovered_model_bootstrap_test"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=120)


class TestDuplicateJobQualnames:
    def test_celery_discovery_rejects_duplicate_job_qualnames(self) -> None:
        def make_job() -> type[Job[None]]:
            class Duplicate(Job[None]):
                def execute(self) -> None:
                    return None

            return Duplicate

        first = make_job()
        second = make_job()
        with pytest.raises(DuplicateJobName, match="Duplicate job qualname"):
            AppComponents.from_classes([first, second])


# ---------------------------------------------------------------------------
# WorkerBootstrapResult — immutability
# ---------------------------------------------------------------------------


class TestWorkerBootstrapResult:
    def test_frozen_prevents_mutation(self) -> None:
        result = WorkerBootstrapResult(
            container=MagicMock(),
            factory=MagicMock(),
            celery_app=MagicMock(),
        )
        untyped_result = cast(Any, result)
        new_container = MagicMock()
        with pytest.raises((dataclasses.FrozenInstanceError, AttributeError)):
            untyped_result.container = new_container


# ---------------------------------------------------------------------------
# bootstrap_worker — task registration
# ---------------------------------------------------------------------------


class TestBootstrapWorkerTaskRegistration:
    def _run(
        self,
        tmp_path: Path,
        scanned_package: ScanPackage,
        extra_cfg: dict[str, Any] | None = None,
        *,
        jobs: tuple[type[Job[Any]], ...] | None = (_SyncJob,),
    ) -> WorkerBootstrapResult:
        """Write a minimal YAML config and call bootstrap_worker."""
        import yaml  # type: ignore[import-untyped]

        cfg: dict[str, Any] = {
            "celery": {
                "broker_url": "memory://",
                "result_backend": "cache+memory://",
                "task_always_eager": True,
            },
            "stores": {
                "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///test.db"},
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
        }
        if extra_cfg:
            cfg.update(extra_cfg)
        cfg["app"] = {"name": "worker", "code_path": ".", **cfg.get("app", {})}
        packages = cfg["app"].get("packages", [])
        if packages:
            package = tmp_path / packages[0]
            package.mkdir()
            (package / "__init__.py").write_text(
                "from loom.core.job.callback import JobCallback\n"
                "from loom.core.job.job import Job\n"
                "from loom.core.model import BaseModel, ColumnField\n"
                "class _SyncJob(Job[int]):\n"
                "    def execute(self, value: int = 0) -> int: return value * 2\n"
                "class _FixtureCallback(JobCallback):\n"
                "    def on_success(self, job_id, result, **context): pass\n"
                "class _DiscoveredModel(BaseModel):\n"
                "    __tablename__ = 'discovered_model_bootstrap_test'\n"
                "    id: int = ColumnField(primary_key=True, autoincrement=True)\n"
                "    name: str = ColumnField(length=120)\n"
            )

        if jobs:
            cfg["app"]["packages"] = [*packages, scanned_package(*jobs)]
        config_path = tmp_path / "worker.yaml"
        config_path.write_text(yaml.dump(cfg))

        from loom.celery.bootstrap import bootstrap_worker

        kwargs: dict[str, Any] = {}
        if jobs is not None:
            kwargs["jobs"] = list(jobs)
        return bootstrap_worker(str(config_path), **kwargs)

    def test_task_registered_with_correct_name(
        self, scanned_package: ScanPackage, tmp_path: Path
    ) -> None:
        result = self._run(tmp_path, scanned_package)
        expected = JobEnvelope.wire_name_for(_SyncJob)
        assert expected in result.celery_app.tasks

    def test_celery_app_is_configured(self, scanned_package: ScanPackage, tmp_path: Path) -> None:
        result = self._run(tmp_path, scanned_package)
        assert result.celery_app.conf.task_always_eager is True

    def test_builds_process_bridge_from_yaml(
        self,
        tmp_path: Path,
        bridge_runtime: tuple[type[adapter.CeleryRuntime], list[CeleryRuntimeConfig]],
    ) -> None:
        import yaml

        runtime_cfg: dict[str, object] = {
            "backend": "trio",
            "use_uvloop": True,
            "shutdown_timeout_ms": 77,
        }
        cfg: dict[str, Any] = {
            "app": {"name": "worker"},
            "celery": {
                "broker_url": "memory://",
                "result_backend": "cache+memory://",
                "task_always_eager": True,
                "runtime": runtime_cfg,
            },
            "stores": {"default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///test.db"}},
        }
        config_path = tmp_path / "worker_with_runtime.yaml"
        config_path.write_text(yaml.dump(cfg))

        runtime_type, settings = bridge_runtime
        project = Project.load(str(config_path))
        project.serve(runtime_type())

        assert len(settings) == 1
        runtime = settings[0]
        assert isinstance(runtime, CeleryRuntimeConfig)
        assert runtime.backend == "trio"
        assert runtime.use_uvloop is True
        assert runtime.shutdown_timeout_ms == 77

    def test_returns_valid_result_type(self, scanned_package: ScanPackage, tmp_path: Path) -> None:
        result = self._run(tmp_path, scanned_package)
        assert isinstance(result, WorkerBootstrapResult)

    def test_registers_each_task_with_the_applications_job_config(
        self, scanned_package: ScanPackage, tmp_path: Path
    ) -> None:
        """The task's time limit comes from ``jobs:``; the ClassVars stay as declared."""
        result = self._run(
            tmp_path, scanned_package, extra_cfg={"jobs": {"_SyncJob": {"timeout": 9}}}
        )

        task = result.celery_app.tasks[JobEnvelope.wire_name_for(_SyncJob)]
        assert task.soft_time_limit == 9
        assert _SyncJob.__timeout__ is None

    def test_pure_job_bootstrap_without_database_section(
        self, scanned_package: ScanPackage, tmp_path: Path
    ) -> None:
        """Database config is optional for jobs that do not access repositories."""
        import yaml

        cfg: dict[str, Any] = {
            "app": {"name": "worker", "packages": [scanned_package(_SyncJob)]},
            "celery": {
                "broker_url": "memory://",
                "result_backend": "cache+memory://",
                "task_always_eager": True,
            },
        }
        config_path = tmp_path / "worker_no_db.yaml"
        config_path.write_text(yaml.dump(cfg))

        with patch.object(worker_init, "connect", wraps=worker_init.connect) as mock_signals:
            result = boot.bootstrap_worker(str(config_path), jobs=[_SyncJob])

        assert isinstance(result, WorkerBootstrapResult)
        mock_signals.assert_called_once()

    def test_discovers_jobs_from_modules_when_jobs_not_passed(
        self, scanned_package: ScanPackage, tmp_path: Path
    ) -> None:
        cfg = {"app": {"packages": ["acme_worker_fixture"]}}
        result = self._run(tmp_path, scanned_package, extra_cfg=cfg, jobs=None)
        expected = JobEnvelope.wire_name_for(_SyncJob)
        assert expected in result.celery_app.tasks

    def test_warns_and_starts_when_no_job_is_discovered(
        self, scanned_package: ScanPackage, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A worker whose first job is still to come starts, with a warning."""
        with caplog.at_level(logging.WARNING, logger="loom.core.discovery.base"):
            result = self._run(tmp_path, scanned_package, jobs=None)

        assert result.celery_app is not None
        assert DiscoveryEvent.NO_JOBS_DISCOVERED in caplog.text

    def test_discovers_jobs_from_package_when_jobs_not_passed(
        self, scanned_package: ScanPackage, tmp_path: Path
    ) -> None:
        result = self._run(
            tmp_path,
            scanned_package,
            extra_cfg={"app": {"packages": ["acme_worker_fixture"]}},
            jobs=None,
        )

        expected = JobEnvelope.wire_name_for(_SyncJob)
        assert expected in result.celery_app.tasks

    def test_registers_the_discovered_callbacks_without_a_callbacks_argument(
        self, scanned_package: ScanPackage, tmp_path: Path
    ) -> None:
        result = self._run(
            tmp_path,
            scanned_package,
            extra_cfg={"app": {"packages": ["acme_worker_fixture"]}},
            jobs=None,
        )

        tasks = result.celery_app.tasks
        assert JobEnvelope.wire_name_for(_SyncJob) in tasks
        assert f"{TASK_CALLBACK_PREFIX}._FixtureCallback" in tasks
        assert f"{TASK_CALLBACK_ERROR_PREFIX}._FixtureCallback" in tasks

    def test_compiles_models_under_the_configured_naming_convention(
        self, scanned_package: ScanPackage, tmp_path: Path
    ) -> None:
        """The worker names constraints as the REST runtime and the migrations do."""
        from loom.stores.sqlalchemy.schema import reset_registry
        from loom.stores.sqlalchemy.session_manager import SessionManager

        cfg = {
            "app": {"packages": ["acme_worker_fixture"]},
            "stores": {
                "default": {
                    "backend": "sqlalchemy",
                    "url": "sqlite+aiosqlite:///test.db",
                    "schema": {"naming_convention": {"pk": "pk_%(table_name)s"}},
                },
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
        }
        try:
            result = self._run(tmp_path, scanned_package, extra_cfg=cfg, jobs=None)
            metadata = result.container.resolve(SessionManager).metadata
            table = metadata.tables[_DiscoveredModel.__tablename__]
            assert table.primary_key.name == f"pk_{_DiscoveredModel.__tablename__}"
        finally:
            reset_registry(naming_convention=None)

    def test_registers_repo_mapping_for_discovered_models(
        self, scanned_package: ScanPackage, tmp_path: Path
    ) -> None:
        cfg = {"app": {"packages": ["acme_worker_fixture"]}}
        result = self._run(tmp_path, scanned_package, extra_cfg=cfg, jobs=None)
        mapped_names = {model.__name__ for model in result.container._repo_bindings}
        assert "_DiscoveredModel" in mapped_names

    def test_starts_without_jobs_or_discovery_with_a_warning(
        self, scanned_package: ScanPackage, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="loom.core.discovery.base"):
            result = self._run(tmp_path, scanned_package, jobs=None)

        assert DiscoveryEvent.NO_JOBS_DISCOVERED in caplog.text
        assert JobEnvelope.wire_name_for(_SyncJob) not in result.celery_app.tasks


_COMPOSITIONS = pytest.mark.parametrize(
    "runtime",
    [
        pytest.param(FastAPIRuntime, id="fastapi"),
        pytest.param(lambda: LambdaRuntime(service="api"), id="lambda-http-other-interface"),
        pytest.param(lambda: LambdaRuntime(service="worker"), id="lambda-jobs"),
        pytest.param(adapter.CeleryRuntime, id="celery"),
    ],
)


@pytest.mark.filterwarnings("ignore:No service serves")
class TestWorkerInterfaces:
    @_COMPOSITIONS
    def test_every_composition_refuses_a_default_crud_the_store_cannot_list(
        self, worker_interfaces: WorkerInterfaces, runtime: Callable[[], Runtime]
    ) -> None:
        project = worker_interfaces.project(
            worker_interfaces.record,
            worker_interfaces.full,
            worker_interfaces.written,
            disable_list=True,
        )

        chosen = runtime()
        with pytest.raises(
            BootstrapError,
            match=(
                r"main_repo: Listable\[worker_interfaces\.<locals>\.Record\] "
                r"is not served by the repository of worker_interfaces\.<locals>\.Record"
            ),
        ):
            project.compose(chosen)

    @_COMPOSITIONS
    def test_every_composition_boots_when_include_names_what_the_store_serves(
        self, worker_interfaces: WorkerInterfaces, runtime: Callable[[], Runtime]
    ) -> None:
        project = worker_interfaces.project(
            worker_interfaces.record, worker_interfaces.read, worker_interfaces.written
        )

        application = project.compose(runtime())

        assert application.kernel.registry.keys() == ("record-label", "record:get")

    @pytest.mark.parametrize(
        ("interface_name", "key", "params", "label_of"),
        [
            ("read", "record:get", {"id": 12, "profile": "default"}, attrgetter("name")),
            ("written", "record-label", {}, str),
        ],
        ids=("generated", "written"),
    )
    async def test_a_scanned_interface_route_runs_by_key_in_the_worker(
        self,
        worker_interfaces: WorkerInterfaces,
        interface_name: str,
        key: str,
        params: dict[str, Any],
        label_of: Callable[[Any], str],
    ) -> None:
        project = worker_interfaces.project(
            worker_interfaces.record, getattr(worker_interfaces, interface_name)
        )
        application = project.compose(adapter.CeleryRuntime())
        invoker = application.kernel.container.resolve(ApplicationInvoker)

        async with application.running(check=False):
            result = await invoker.invoke_name(key, params=params)

        assert label_of(result) == "Sample"

    def test_a_discovered_use_case_brings_no_model(
        self, worker_interfaces: WorkerInterfaces
    ) -> None:
        project = worker_interfaces.project(worker_interfaces.label, worker_interfaces.written)

        assert adapter.CeleryRuntime().recipe(project).discovered.models == ()

    def test_generated_crud_over_an_unscanned_model_is_refused(
        self, worker_interfaces: WorkerInterfaces
    ) -> None:
        project = worker_interfaces.project(worker_interfaces.read)

        with pytest.raises(
            InvalidUse,
            match=r"RecordReads generates CRUD routes over Record, which discovery did not "
            r"find\. Add its package to app\.packages so its repository is registered\.",
        ):
            project.compose(adapter.CeleryRuntime())

    def test_a_discovered_model_without_an_interface_has_no_crud_keys(
        self, worker_interfaces: WorkerInterfaces
    ) -> None:
        project = worker_interfaces.project(worker_interfaces.record)

        application = project.compose(adapter.CeleryRuntime())

        assert not application.kernel.registry.has("record:list")
