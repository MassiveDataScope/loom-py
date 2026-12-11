"""``ETLRunner`` resolves the environment through the central resolver.

The runner takes the logger defaults from the environment and, when built
from a configuration file, runs the deploy checks in production and staging,
like ``create_app`` and the Celery worker.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import yaml

from loom.core.checks import DeployCheckError
from loom.core.config import ConfigContext
from loom.core.environment_variables import ENVIRONMENT_VARIABLE
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl import StorageConfig
from loom.etl.runner import ETLRunner
from tests.helpers.deploy_checks import (
    APP_WITH_AN_UNKNOWN_GROUP,
    ONLY_BILLING,
    UNKNOWN_GROUP_WARNING,
    FailingCheckModule,
    write_failing_check_module,
)
from tests.helpers.loggers import CapturedLog


@pytest.fixture
def check(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FailingCheckModule:
    module = write_failing_check_module(tmp_path)
    monkeypatch.syspath_prepend(str(module.directory))
    return module


def _storage(tmp_path: Path) -> dict[str, Any]:
    return {"defaults": {"table_path": {"uri": str(tmp_path / "lake")}}}


def _yaml(tmp_path: Path, check: FailingCheckModule) -> str:
    area, key = check.trigger.split(".")
    document = {
        "storage": _storage(tmp_path),
        "checks": check.checks_section(),
        area: {key: True},
    }
    path = tmp_path / "etl.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return str(path)


class TestRunnerEnvironment:
    @pytest.mark.parametrize("environment", ["production", "staging"])
    def test_a_deployed_runner_from_yaml_runs_the_deploy_checks(
        self, tmp_path: Path, check: FailingCheckModule, environment: str
    ) -> None:
        path = _yaml(tmp_path, check)

        with pytest.raises(DeployCheckError, match=check.check_id):
            ETLRunner.from_yaml(path, environment=environment)

    def test_the_selector_variable_reaches_the_runner(
        self, tmp_path: Path, check: FailingCheckModule, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = _yaml(tmp_path, check)
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")

        with pytest.raises(DeployCheckError, match=check.check_id):
            ETLRunner.from_yaml(path)

    def test_a_deployed_runner_from_yaml_runs_the_check_sets_it_is_given(
        self, tmp_path: Path
    ) -> None:
        path = tmp_path / "etl.yaml"
        path.write_text(yaml.safe_dump({"storage": _storage(tmp_path), "billing": {}}))

        with pytest.raises(DeployCheckError, match=r"billing\.gateway\.E001"):
            ETLRunner.from_yaml(str(path), environment="production", installed=ONLY_BILLING)

    def test_a_deployed_runner_from_config_runs_the_check_sets_it_is_given(self) -> None:
        context = ConfigContext.from_dict({"billing": {}})

        with pytest.raises(DeployCheckError, match=r"billing\.gateway\.E001"):
            ETLRunner.from_config(
                StorageConfig(),
                config_context=context,
                environment="production",
                installed=ONLY_BILLING,
            )

    def test_a_deployed_runner_from_yaml_warns_of_an_entry_point_group_nothing_provides(
        self, tmp_path: Path, installed: InstalledEntryPoints, caplog: pytest.LogCaptureFixture
    ) -> None:
        path = tmp_path / "etl.yaml"
        document = {"storage": _storage(tmp_path), "app": APP_WITH_AN_UNKNOWN_GROUP}
        path.write_text(yaml.safe_dump(document), encoding="utf-8")

        ETLRunner.from_yaml(str(path), environment="production", installed=installed)

        assert CapturedLog(caplog, "loom.core.checks").entries == [UNKNOWN_GROUP_WARNING]

    def test_a_deployed_runner_from_config_warns_of_an_entry_point_group_nothing_provides(
        self, installed: InstalledEntryPoints, caplog: pytest.LogCaptureFixture
    ) -> None:
        context = ConfigContext.from_dict({"app": APP_WITH_AN_UNKNOWN_GROUP})

        ETLRunner.from_config(
            StorageConfig(), config_context=context, environment="production", installed=installed
        )

        assert CapturedLog(caplog, "loom.core.checks").entries == [UNKNOWN_GROUP_WARNING]

    def test_a_local_runner_runs_no_check(self, tmp_path: Path, check: FailingCheckModule) -> None:
        runner = ETLRunner.from_yaml(_yaml(tmp_path, check), environment="development")

        assert isinstance(runner, ETLRunner)

    def test_the_logger_takes_the_environment_of_the_runner(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        ETLRunner.from_dict(
            _storage(tmp_path),
            {"log": {"enabled": True, "format": "json", "level": "INFO"}},
            environment="test",
        )
        logging.getLogger("tests.etl").warning("etl.check_done")

        assert json.loads(capsys.readouterr().out)["deployment.environment.name"] == "test"

    def test_an_override_variable_reaches_the_storage_config(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = tmp_path / "etl.yaml"
        path.write_text(yaml.safe_dump({"storage": _storage(tmp_path)}), encoding="utf-8")
        overridden = str(tmp_path / "overridden")
        monkeypatch.setenv("LOOM__STORAGE__DEFAULTS__TABLE_PATH__URI", overridden)

        with patch.object(ETLRunner, "_assemble") as assemble:
            ETLRunner.from_yaml(str(path), environment="development")

        assert assemble.call_args.args[0].defaults.table_path.uri == overridden

    def test_a_config_directory_layers_the_overlay_of_the_environment(
        self, tmp_path: Path, check: FailingCheckModule
    ) -> None:
        area, key = check.trigger.split(".")
        base = {"storage": _storage(tmp_path), "checks": check.checks_section()}
        (tmp_path / "base.yaml").write_text(yaml.safe_dump(base), encoding="utf-8")
        overlay = {area: {key: True}}
        (tmp_path / "staging.yaml").write_text(yaml.safe_dump(overlay), encoding="utf-8")

        with pytest.raises(DeployCheckError, match=check.check_id):
            ETLRunner.from_yaml(str(tmp_path), environment="staging")

    def test_a_config_directory_without_the_overlay_loads_the_base(
        self, tmp_path: Path, check: FailingCheckModule
    ) -> None:
        base = {"storage": _storage(tmp_path), "checks": check.checks_section()}
        (tmp_path / "base.yaml").write_text(yaml.safe_dump(base), encoding="utf-8")

        runner = ETLRunner.from_yaml(str(tmp_path), environment="production")

        assert isinstance(runner, ETLRunner)

    def test_the_checks_run_before_the_agent_runner_is_built(
        self, tmp_path: Path, check: FailingCheckModule, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = _yaml(tmp_path, check)
        agents_from = MagicMock()
        monkeypatch.setattr(ETLRunner, "_agents_from", agents_from)

        with pytest.raises(DeployCheckError):
            ETLRunner.from_yaml(path, environment="production")

        agents_from.assert_not_called()
