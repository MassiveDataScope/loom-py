"""``ETLRunner`` resolves the environment through the central resolver.

The runner takes the logger defaults from the environment and, when built
from a configuration file, runs the deploy checks in a deployed environment,
like ``create_app`` and the Celery worker.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest
import yaml

from loom.core.checks import DeployCheckError
from loom.core.config import ConfigContext
from loom.core.environment_variables import ENVIRONMENT_VARIABLE
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl.runner import ETLRunner
from loom.etl.storage import StorageConfig
from loom.testing import make
from tests.helpers.deploy_checks import (
    APP_WITH_AN_UNKNOWN_GROUP,
    ONLY_BILLING,
    UNKNOWN_GROUP_WARNING,
    FailingCheckModule,
)
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.engine_doubles import CountingETLEngine

_AGENTS_WITHOUT_ENGINE = {"agents": {}}


class TestRunnerEnvironment:
    @pytest.mark.parametrize(
        "environment", ["production", "staging"], ids=["production", "staging"]
    )
    def test_a_deployed_runner_from_yaml_runs_the_deploy_checks(
        self, runner_yaml: str, check: FailingCheckModule, environment: str
    ) -> None:
        with pytest.raises(DeployCheckError, match=check.check_id):
            ETLRunner.from_yaml(runner_yaml, environment=environment)

    def test_the_selector_variable_reaches_the_runner(
        self, runner_yaml: str, check: FailingCheckModule, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")

        with pytest.raises(DeployCheckError, match=check.check_id):
            ETLRunner.from_yaml(runner_yaml)

    def test_a_deployed_runner_from_yaml_runs_the_check_sets_it_is_given(
        self, tmp_path: Path, lake_storage: dict[str, object]
    ) -> None:
        path = tmp_path / "etl.yaml"
        path.write_text(yaml.safe_dump({"storage": lake_storage, "billing": {}}))

        with pytest.raises(DeployCheckError, match=r"billing\.gateway\.E001"):
            ETLRunner.from_yaml(str(path), environment="production", installed=ONLY_BILLING)

    def test_a_deployed_runner_from_config_runs_the_check_sets_it_is_given(self) -> None:
        context = ConfigContext.from_dict({"billing": {}})

        with pytest.raises(DeployCheckError, match=r"billing\.gateway\.E001"):
            ETLRunner.from_config(
                make(StorageConfig),
                config_context=context,
                environment="production",
                installed=ONLY_BILLING,
            )

    def test_a_deployed_runner_from_yaml_warns_of_an_entry_point_group_nothing_provides(
        self,
        tmp_path: Path,
        lake_storage: dict[str, object],
        installed: InstalledEntryPoints,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        path = tmp_path / "etl.yaml"
        document = {"storage": lake_storage, "app": APP_WITH_AN_UNKNOWN_GROUP}
        path.write_text(yaml.safe_dump(document), encoding="utf-8")

        ETLRunner.from_yaml(str(path), environment="production", installed=installed)

        assert CapturedLog(caplog, "loom.core.checks").entries == [UNKNOWN_GROUP_WARNING]

    def test_a_deployed_runner_from_config_warns_of_an_entry_point_group_nothing_provides(
        self, installed: InstalledEntryPoints, caplog: pytest.LogCaptureFixture
    ) -> None:
        context = ConfigContext.from_dict({"app": APP_WITH_AN_UNKNOWN_GROUP})

        ETLRunner.from_config(
            make(StorageConfig),
            config_context=context,
            environment="production",
            installed=installed,
        )

        assert CapturedLog(caplog, "loom.core.checks").entries == [UNKNOWN_GROUP_WARNING]

    def test_a_local_runner_runs_no_check(self, runner_yaml: str) -> None:
        runner = ETLRunner.from_yaml(runner_yaml, environment="local")

        assert isinstance(runner, ETLRunner)

    def test_the_logger_takes_the_environment_of_the_runner(
        self, lake_storage: dict[str, object], capsys: pytest.CaptureFixture[str]
    ) -> None:
        ETLRunner.from_dict(
            lake_storage,
            observability={"log": {"enabled": True, "format": "json", "level": "INFO"}},
            environment="test",
        )
        logging.getLogger("tests.etl").warning("etl.check_done")

        assert json.loads(capsys.readouterr().out)["deployment.environment.name"] == "test"

    def test_an_override_variable_reaches_the_storage_config(
        self,
        tmp_path: Path,
        lake_storage: dict[str, object],
        counting_installed: InstalledEntryPoints,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        path = tmp_path / "etl.yaml"
        path.write_text(yaml.safe_dump({"storage": lake_storage}), encoding="utf-8")
        overridden = str(tmp_path / "overridden")
        monkeypatch.setenv("LOOM__STORAGE__DEFAULTS__TABLE_PATH__URI", overridden)

        ETLRunner.from_yaml(str(path), environment="local", installed=counting_installed)

        assert CountingETLEngine.table_path_uris == [overridden]

    def test_a_config_directory_layers_the_overlay_of_the_environment(
        self, tmp_path: Path, lake_storage: dict[str, object], check: FailingCheckModule
    ) -> None:
        area, key = check.trigger.split(".")
        base = {"storage": lake_storage, "checks": check.checks_section()}
        (tmp_path / "base.yaml").write_text(yaml.safe_dump(base), encoding="utf-8")
        overlay = {area: {key: True}}
        (tmp_path / "staging.yaml").write_text(yaml.safe_dump(overlay), encoding="utf-8")

        with pytest.raises(DeployCheckError, match=check.check_id):
            ETLRunner.from_yaml(str(tmp_path), environment="staging")

    def test_a_config_directory_without_the_overlay_loads_the_base(
        self, tmp_path: Path, lake_storage: dict[str, object], check: FailingCheckModule
    ) -> None:
        base = {"storage": lake_storage, "checks": check.checks_section()}
        (tmp_path / "base.yaml").write_text(yaml.safe_dump(base), encoding="utf-8")

        runner = ETLRunner.from_yaml(str(tmp_path), environment="production")

        assert isinstance(runner, ETLRunner)

    def test_the_checks_run_before_the_agent_runner_is_built(
        self, tmp_path: Path, lake_storage: dict[str, object]
    ) -> None:
        path = tmp_path / "etl.yaml"
        document = {"storage": lake_storage, "billing": {}, "ai": _AGENTS_WITHOUT_ENGINE}
        path.write_text(yaml.safe_dump(document))

        with pytest.raises(DeployCheckError, match=r"billing\.gateway\.E001"):
            ETLRunner.from_yaml(str(path), environment="production", installed=ONLY_BILLING)
