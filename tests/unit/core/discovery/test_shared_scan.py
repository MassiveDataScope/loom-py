from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from loom.celery.runtime import CeleryRuntime
from loom.composition import Application, Runtime
from loom.composition.project import Project
from loom.core.config import ConfigError
from loom.core.discovery.base import AppComponents, UndiscoveredJob
from loom.core.discovery.scanner import PackageScanner
from loom.core.job.job import Job
from loom.core.stores.repository import RepositoryCatalog
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.services import ServicesConfig
from loom.serverless.aws.lambda_.trigger_jobs import ServiceJobs
from tests.helpers.package_writer import PackageWriter, ScanPackage

_MODEL = (
    "from loom.core.model import BaseModel, ColumnField\n"
    "class AcmeProduct(BaseModel):\n"
    "    __tablename__ = 'acme_products'\n"
    "    id: int = ColumnField(primary_key=True, autoincrement=True)\n"
)
_JOB = (
    "from loom.core.command import Command\n"
    "from loom.core.job.job import Job\n"
    "from loom.core.use_case.markers import Input\n"
    "class AcmeNotice(Command, frozen=True):\n"
    "    text: str\n"
    "class AcmeJob(Job[None]):\n"
    "    async def execute(self, notice: AcmeNotice = Input()) -> None: ...\n"
)
_USE_CASE = (
    "from loom.core.use_case.use_case import UseCase\n"
    "class AcmePing(UseCase[object, str]):\n"
    "    async def execute(self) -> str:\n"
    "        return 'pong'\n"
)
_STORES = "stores:\n  default:\n    backend: sqlalchemy\n    url: sqlite+aiosqlite:///\n"
_CELERY = "celery:\n  broker_url: memory://\n  result_backend: cache+memory://\n"
_LAMBDA = (
    "services:\n"
    "  worker:\n"
    "    runtime: {kind: lambda}\n"
    "    trigger:\n"
    "      source: jobs\n"
    "      queue:\n"
    "        name: jobs\n"
    "  notify:\n"
    "    runtime: {kind: lambda}\n"
    "    trigger:\n"
    "      source: eventbridge\n"
    "      job: AcmeJob\n"
    "      identity:\n"
    "        subject: acme-system\n"
)

_JOBS_LAMBDA = (
    "sqs:\n  queues:\n    jobs:\n      url: https://sqs.eu-west-1.amazonaws.com/1/jobs\n"
    "services:\n  worker:\n    runtime: {kind: lambda}\n    trigger:\n"
    "      source: jobs\n      queue:\n        name: jobs\n"
)


class _AcmeExplicitJob(Job[None]):
    async def execute(self) -> None: ...


@pytest.fixture
def scans(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """One entry per call of ``PackageScanner.discover``."""
    calls: list[int] = []
    scan = PackageScanner.discover

    def counted(self: PackageScanner, **kwargs: Any) -> AppComponents:
        calls.append(1)
        return scan(self, **kwargs)

    monkeypatch.setattr(PackageScanner, "discover", counted)
    return calls


@pytest.fixture
def write_config(tmp_path: Path) -> Callable[[str, str], str]:
    """Write ``app.yaml`` naming *packages* and holding *sections*; return its path."""

    def write(packages: str, sections: str = "") -> str:
        config = tmp_path / "app.yaml"
        config.write_text(f"app:\n  name: acme\n  packages: {packages}\n{sections}")
        return str(config)

    return write


class TestWorkerDiscoveryErrors:
    @pytest.mark.parametrize(
        "adapter",
        [
            pytest.param(lambda: FastAPIRuntime(), id="rest"),
            pytest.param(lambda: CeleryRuntime(), id="celery"),
            pytest.param(lambda: LambdaRuntime(service="worker"), id="lambda-jobs"),
        ],
    )
    @pytest.mark.parametrize(
        ("files", "cause"),
        [
            pytest.param({"broken.py": "raise RuntimeError('boom')\n"}, RuntimeError, id="raises"),
            pytest.param({"broken.py": "import acme_absent\n"}, ImportError, id="missing-import"),
        ],
    )
    def test_a_package_that_cannot_be_scanned_fails_the_start_with_the_cause_chained(
        self,
        write_config: Callable[[str, str], str],
        write_package: PackageWriter,
        adapter: Callable[[], Any],
        files: dict[str, str],
        cause: type[Exception],
    ) -> None:
        write_package("acme_failing", files)
        config = write_config("[acme_failing]", _STORES + _CELERY + _LAMBDA)
        project = Project.load(config, environment="test")
        built = adapter()

        with pytest.raises(ConfigError, match="acme_failing.broken") as error:
            project.compose(built)

        assert isinstance(error.value.__cause__, cause)

    def test_an_unknown_package_fails_the_start_naming_it(
        self, write_config: Callable[[str, str], str]
    ) -> None:
        config = write_config("[acme_unknown]", _CELERY)
        project = Project.load(config, environment="test")
        runtime = CeleryRuntime()

        with pytest.raises(ConfigError, match="acme_unknown") as error:
            project.compose(runtime)

        assert isinstance(error.value.__cause__, ImportError)

    @pytest.mark.parametrize(
        ("runtime", "sections"),
        [
            pytest.param(lambda: CeleryRuntime(jobs=[_AcmeExplicitJob]), _CELERY, id="celery"),
            pytest.param(
                lambda: LambdaRuntime(service="worker", jobs=[_AcmeExplicitJob]),
                _JOBS_LAMBDA,
                id="lambda-jobs",
            ),
        ],
    )
    def test_an_explicit_job_the_scan_does_not_find_is_refused(
        self,
        write_config: Callable[[str, str], str],
        runtime: Callable[[], Runtime],
        sections: str,
    ) -> None:
        project = Project.load(write_config("[]", sections), environment="test")
        built = runtime()

        with pytest.raises(
            UndiscoveredJob,
            match=r"jobs= names _AcmeExplicitJob, which app\.packages does not discover",
        ):
            project.compose(built)

    def test_explicit_jobs_keep_the_discovered_ones_executable(
        self,
        write_config: Callable[[str, str], str],
        write_package: PackageWriter,
        scanned_package: ScanPackage,
    ) -> None:
        write_package("acme_shared", {"jobs.py": _JOB})
        packages = f"[acme_shared, {scanned_package(_AcmeExplicitJob)}]"
        project = Project.load(write_config(packages, _CELERY), environment="test")

        application = project.compose(CeleryRuntime(jobs=[_AcmeExplicitJob]))

        assert [job.__name__ for job in application.discovered.jobs] == [
            "AcmeJob",
            "_AcmeExplicitJob",
        ]


class TestOneScanAcrossEntryPoints:
    def test_every_entry_point_sees_the_same_models_from_one_scan(
        self,
        write_config: Callable[[str, str], str],
        write_package: PackageWriter,
        scans: list[int],
    ) -> None:
        write_package("acme_shared", {"models.py": _MODEL, "jobs.py": _JOB, "cases.py": _USE_CASE})
        config = write_config("[acme_shared]", _STORES + _CELERY + _LAMBDA)
        project = Project.load(config, environment="test")
        adapters: dict[str, Callable[[], Any]] = {
            "rest": lambda: FastAPIRuntime(),
            "celery": lambda: CeleryRuntime(),
            "lambda": lambda: LambdaRuntime(service="worker"),
        }

        applications: dict[str, Application] = {
            name: project.compose(adapter()) for name, adapter in adapters.items()
        }
        ServiceJobs.resolve(
            project.config, ServicesConfig.declared_in(project.config), project.discovered.jobs, ()
        )

        (expected,) = {app.discovered.models for app in applications.values()}
        assert [model.__name__ for model in expected] == ["AcmeProduct"]
        for application in applications.values():
            catalog = application.kernel.container.resolve(RepositoryCatalog)
            assert catalog.for_table("acme_products") is not None
        assert len(scans) == 1

    def test_loom_check_reads_the_jobs_from_one_scan(
        self,
        write_config: Callable[[str, str], str],
        write_package: PackageWriter,
        scans: list[int],
    ) -> None:
        write_package("acme_shared", {"models.py": _MODEL, "jobs.py": _JOB})
        config = write_config("[acme_shared]", _LAMBDA)
        written = Project.as_written(config, environment="test")
        written.check(excluded=("app.rest",))

        declared = ServicesConfig.declared_in(written.config)
        ServiceJobs.resolve(written.config, declared, written.discovered.jobs, ())
        ServiceJobs.resolve(written.config, declared, written.discovered.jobs, ())

        assert [job.__name__ for job in written.discovered.jobs] == ["AcmeJob"]
        assert len(scans) == 1

    def test_loom_check_and_the_project_discover_the_same_classes(
        self, write_config: Callable[[str, str], str], write_package: PackageWriter
    ) -> None:
        write_package("acme_shared", {"models.py": _MODEL, "jobs.py": _JOB})
        config = write_config("[acme_shared]", _LAMBDA)

        written = Project.as_written(config, environment="test")
        written.check(excluded=("app.rest",))
        project = Project.load(config, environment="test")

        assert written.discovered.models == project.discovered.models
        assert written.discovered.jobs == project.discovered.jobs

    def test_an_event_trigger_naming_an_unscanned_job_is_refused(
        self, write_config: Callable[[str, str], str], write_package: PackageWriter
    ) -> None:
        write_package("acme_shared", {"models.py": _MODEL})
        config = write_config("[acme_shared]", _LAMBDA)
        written = Project.as_written(config, environment="test")
        written.check(excluded=("app.rest",))

        with pytest.raises(ConfigError, match="AcmeJob"):
            ServiceJobs.resolve(
                written.config,
                ServicesConfig.declared_in(written.config),
                written.discovered.jobs,
                (),
            )
