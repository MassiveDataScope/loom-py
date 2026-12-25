"""The ETL check set: ``loom check`` compiles the pipelines ``app.packages`` discovers."""

from __future__ import annotations

import subprocess
import sys
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.etl.checks import CHECKS
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLPipeline, ETLProcess, ETLStep
from tests.helpers.deploy_checks import DeployReportFactory
from tests.unit.etl.doubles import RunDateIgnoredParams
from tests.unit.etl.temp.doubles import SalesPipeline

_STORAGE = ConfigContext.from_dict({"storage": {}})
_NO_STORAGE = ConfigContext.from_dict({})

_START_UP = """
import sys
from importlib.metadata import EntryPoint

from loom.core.checks import DEPLOY_CHECKS_GROUP, CheckRun, DeployCheckError
from loom.core.config import ConfigContext
from loom.core.environment import Environment
from loom.core.plugins.entrypoints import InstalledEntryPoints

storage = EntryPoint("storage", "tests.helpers.deploy_checks:BILLING_CHECKS", DEPLOY_CHECKS_GROUP)
config = ConfigContext.from_dict({"storage": {}})
try:
    CheckRun(config, InstalledEntryPoints([storage]), Environment.PRODUCTION).enforce()
except DeployCheckError as refused:
    print(*(result.id for result in refused.results), "loom.etl.checks" in sys.modules)
"""


class _StepWithoutExecute(ETLStep[RunDateIgnoredParams]):
    target = IntoTable("mart.price").replace()
    execute = None  # type: ignore[assignment]


class _Unrunnable(ETLProcess[RunDateIgnoredParams]):
    steps = [_StepWithoutExecute]


class _Daily(ETLPipeline[RunDateIgnoredParams]):
    processes = [_Unrunnable]


class _Base(ETLPipeline):  # type: ignore[type-arg]
    """Declares neither params nor processes."""


class _Extension(_Base, ETLPipeline[RunDateIgnoredParams]):
    processes = SalesPipeline.processes


class TestPipelineChecks:
    def test_names_every_broken_pipeline_and_a_base_nothing_scanned_extends(
        self, deploy_report: DeployReportFactory
    ) -> None:
        scan = partial(AppComponents.from_classes, (_Daily, SalesPipeline, _Base))

        (result,) = deploy_report(_STORAGE, scan=scan, application=CHECKS).results

        assert result.id == "loom.etl.E001"
        assert [part.partition(":")[0] for part in result.message.split(" | ")] == [
            "_Daily",
            "_Base",
        ]

    @pytest.mark.parametrize(
        ("config", "classes", "ids"),
        [
            pytest.param(_STORAGE, (_Base, _Extension), [], id="base-with-its-extension"),
            pytest.param(_STORAGE, (), ["loom.etl.W001"], id="storage-without-pipelines"),
            pytest.param(_NO_STORAGE, (), [], id="no-storage"),
        ],
    )
    def test_only_storage_without_a_pipeline_warns(
        self,
        deploy_report: DeployReportFactory,
        config: ConfigContext,
        classes: tuple[type[Any], ...],
        ids: list[str],
    ) -> None:
        scan = partial(AppComponents.from_classes, classes)

        report = deploy_report(config, scan=scan, application=CHECKS)

        assert [result.id for result in report.results] == ids

    def test_start_up_runs_an_installed_storage_check_and_not_these(self) -> None:
        result = subprocess.run(
            [sys.executable, "-c", _START_UP],
            capture_output=True,
            text=True,
            check=False,
            cwd=Path(__file__).resolve().parents[3],
        )

        assert result.stdout.split() == ["billing.gateway.E001", "False"], result.stderr
