"""Start-up and ``loom check`` run the same deploy checks for one configuration and scope."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from loom.celery.runtime import CeleryRuntime
from loom.composition.project import Project
from loom.core.checks import (
    CheckRun,
    CheckScope,
    DeployCheckError,
    DeployReport,
)
from loom.core.config import ConfigContext, ConfigError
from loom.core.discovery.scanner import PackageScanner
from loom.core.environment import Environment
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.testing import make
from tests.helpers.composition import WriteConfig, composition_project
from tests.helpers.deploy_checks import EMPTY_SCAN, DeployReportFactory
from tests.helpers.lambda_jobs import jobs_trigger
from tests.helpers.lambda_services import lambda_service
from tests.helpers.package_writer import PackageWriter
from tests.unit.rest import served_apis

_JWT = {
    "secret_path": "${oc.env:ACME_JWT_NOBODY_SETS}",
    "audience": "acme-api",
    "issuer": "acme-idp",
}
_DOCUMENT = {
    "app": {"name": "acme", "entry": "fastapi", "rest": {"auth": {"jwt": _JWT}}},
    "stores": {"main": {"backend": "sqlalchemy", "schema": {"audit": {"enabled": False}}}},
}
_USE_CASE = (
    "from loom.core.use_case.use_case import UseCase\n"
    "class AcmePing(UseCase[object, str]):\n"
    "    async def execute(self) -> str:\n"
    "        return 'pong'\n"
)


class _ReportParity:
    @staticmethod
    def _ids(report: DeployReport) -> list[str]:
        return [result.id for result in report.results]


class TestStartUpAndCheckParity(_ReportParity):
    def test_both_report_the_same_ids_for_one_configuration_and_scope(
        self, write_config: WriteConfig, installed: InstalledEntryPoints
    ) -> None:
        scope = CheckScope(required=frozenset({"app.rest"}))

        report = Project.as_written(
            write_config(_DOCUMENT), environment="test", installed=installed
        ).check()
        started = make(
            CheckRun,
            config=ConfigContext.from_dict(_DOCUMENT),
            installed=installed,
            environment=Environment.PRODUCTION,
            scan=EMPTY_SCAN,
        ).enforce(scope)

        assert started is not None
        assert self._ids(report) == self._ids(started)
        assert "loom.audit.W001" in self._ids(started)


class TestDiscoveredModelDeclarations:
    def test_check_refuses_a_store_filled_key_after_a_forward_reference_resolves(
        self, write_config: WriteConfig, write_package: PackageWriter
    ) -> None:
        package = "deferred_key_models"
        write_package(
            package,
            {
                "__init__.py": """\
from datetime import datetime
from loom.core.model import BaseModel, BusinessKey, CreatedAtField

class Order(BaseModel):
    __tablename__ = "orders"
    __business_key__ = BusinessKey("stamp")
    stamp: "Timestamp" = CreatedAtField()

Timestamp = datetime
"""
            },
        )
        project = Project.as_written(
            write_config({"app": {"name": "orders", "packages": [package]}}), environment="test"
        )

        with pytest.raises(ConfigError, match=r"^Order\.stamp is in __business_key__"):
            project.check()


class TestLambdaHttpParity(_ReportParity):
    def test_check_requires_app_rest_for_a_lambda_http_service_as_start_up_does(
        self,
        deploy_report: DeployReportFactory,
        write_config: WriteConfig,
        lambda_with: Callable[[dict[str, object]], dict[str, dict[str, object]]],
    ) -> None:
        packages = [served_apis.__name__]
        service = lambda_service({"source": "http", "interfaces": [served_apis.OrdersApi.__name__]})
        document = lambda_with(service)
        document["app"]["packages"] = packages
        written = Project.as_written(write_config(document), environment="test")

        report = written.check()
        started = deploy_report(
            ConfigContext.from_dict(document),
            scope=CheckScope(required=frozenset({"app.rest"})),
            scan=PackageScanner(packages, installed=written.installed).discover,
        )

        assert self._ids(report) == self._ids(started)
        assert {"loom.rest.E001", "loom.rest.W004"} <= set(self._ids(started))

    def test_a_lambda_without_an_http_service_does_not_require_app_rest(
        self,
        write_config: WriteConfig,
        lambda_with: Callable[[dict[str, object]], dict[str, dict[str, object]]],
    ) -> None:
        path = write_config(lambda_with(lambda_service(jobs_trigger())))

        report = Project.as_written(path, environment="test").check()

        assert "app.rest (not declared)" in [s.describe() for s in report.skipped]


class TestRecipeScopes:
    def test_a_fastapi_process_without_app_rest_still_fails_on_the_missing_authentication(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        package = tmp_path / "acme_scope_pkg"
        package.mkdir()
        (package / "__init__.py").write_text("")
        (package / "cases.py").write_text(_USE_CASE)
        monkeypatch.syspath_prepend(str(tmp_path))
        project = composition_project(
            ConfigContext.from_dict({"app": {"name": "acme", "packages": ["acme_scope_pkg"]}}),
            environment=Environment.PRODUCTION,
        )

        with pytest.raises(DeployCheckError, match=r"loom\.rest\.E001"):
            project.compose(FastAPIRuntime())

    def test_a_worker_reports_app_rest_as_left_out_by_the_process(self) -> None:
        document = {
            "app": {"name": "acme", "rest": {}},
            "celery": {"broker_url": "memory://", "result_backend": "cache+memory://"},
        }
        project = composition_project(
            ConfigContext.from_dict(document), environment=Environment.PRODUCTION
        )
        recipe = CeleryRuntime(jobs=[]).recipe(project)

        report = make(
            CheckRun,
            config=project.config,
            installed=project.installed,
            environment=project.environment,
        ).enforce(recipe.check_scope)

        assert report is not None
        assert "app.rest (left out by the process)" in [s.describe() for s in report.skipped]
        assert not report.errors
