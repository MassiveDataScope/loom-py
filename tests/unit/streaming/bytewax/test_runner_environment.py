"""``StreamingRunner`` resolves the environment through the central resolver.

The runner takes the logger defaults from the environment and runs the
deploy checks in production and staging, whichever way it gets its
configuration.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from tests.helpers.version_limited_extras import require_bytewax

require_bytewax()

from bytewax.dataflow import Dataflow  # noqa: E402

from loom.core.checks import DeployCheckError  # noqa: E402
from loom.core.config import ConfigContext, ConfigError  # noqa: E402
from loom.core.environment_variables import ENVIRONMENT_VARIABLE  # noqa: E402
from loom.core.plugins.entrypoints import InstalledEntryPoints  # noqa: E402
from loom.streaming.bytewax.runner import StreamingRunner  # noqa: E402
from loom.streaming.graph._flow import StreamFlow  # noqa: E402
from tests.helpers.deploy_checks import (  # noqa: E402
    APP_WITH_AN_UNKNOWN_GROUP,
    ONLY_BILLING,
    UNKNOWN_GROUP_WARNING,
    FailingCheckModule,
    write_failing_check_module,
)
from tests.helpers.loggers import CapturedLog  # noqa: E402
from tests.helpers.store_plugins import NO_PLUGIN  # noqa: E402
from tests.unit.streaming.bytewax.cases import AcmeOrder, AcmeResult  # noqa: E402

_KAFKA: dict[str, Any] = {
    "consumer": {
        "brokers": ["localhost:9092"],
        "group_id": "test",
        "delivery": "at_most_once",
        "topics": ["orders.in"],
    },
    "producer": {"brokers": ["localhost:9092"], "client_id": "p", "topic": "orders.out"},
}


@pytest.fixture
def check(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FailingCheckModule:
    module = write_failing_check_module(tmp_path)
    monkeypatch.syspath_prepend(str(module.directory))
    return module


def _config(check: FailingCheckModule) -> dict[str, Any]:
    area, key = check.trigger.split(".")
    return {"kafka": _KAFKA, "checks": check.checks_section(), area: {key: True}}


class TestDeployedRunnerChecks:
    @pytest.mark.parametrize("environment", ["production", "staging"])
    def test_a_deployed_runner_runs_the_deploy_checks(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        check: FailingCheckModule,
        environment: str,
    ) -> None:
        config = _config(check)

        with pytest.raises(DeployCheckError, match=check.check_id):
            StreamingRunner.from_dict(bytewax_stream_flow, config, environment=environment)

    def test_the_selector_variable_reaches_the_runner(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        check: FailingCheckModule,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")

        config = _config(check)

        with pytest.raises(DeployCheckError, match=check.check_id):
            StreamingRunner.from_dict(bytewax_stream_flow, config)

    def test_a_deployed_runner_runs_the_check_sets_it_is_given(
        self, bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult]
    ) -> None:
        with pytest.raises(DeployCheckError, match=r"billing\.gateway\.E001"):
            StreamingRunner.from_dict(
                bytewax_stream_flow,
                {"kafka": _KAFKA, "billing": {}},
                environment="production",
                installed=ONLY_BILLING,
            )

    def test_a_deployed_runner_from_yaml_runs_the_check_sets_it_is_given(
        self, bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult], tmp_path: Path
    ) -> None:
        path = tmp_path / "streaming.yaml"
        path.write_text(yaml.safe_dump({"kafka": _KAFKA, "billing": {}}), encoding="utf-8")

        with pytest.raises(DeployCheckError, match=r"billing\.gateway\.E001"):
            StreamingRunner.from_yaml(
                bytewax_stream_flow, str(path), environment="production", installed=ONLY_BILLING
            )

    def test_a_deployed_runner_warns_of_an_entry_point_group_nothing_provides(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        installed: InstalledEntryPoints,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        config = {"kafka": _KAFKA, "app": APP_WITH_AN_UNKNOWN_GROUP}

        StreamingRunner.from_dict(
            bytewax_stream_flow, config, environment="production", installed=installed
        )

        assert CapturedLog(caplog, "loom.core.checks").entries == [UNKNOWN_GROUP_WARNING]

    def test_a_runner_compiles_with_the_store_plugins_it_is_given(
        self, bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult]
    ) -> None:
        config = {"kafka": _KAFKA, "stores": {"default": {"backend": "none"}}}

        with pytest.raises(ConfigError, match="Unknown store plugin 'none'"):
            StreamingRunner.from_dict(
                bytewax_stream_flow, config, environment="development", installed=NO_PLUGIN
            )


class TestLocalRunner:
    def test_a_local_runner_runs_no_check(
        self, bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult], check: FailingCheckModule
    ) -> None:
        runner = StreamingRunner.from_dict(
            bytewax_stream_flow, _config(check), environment="development"
        )

        assert isinstance(runner, StreamingRunner)


class TestRunWithConfigChecks:
    def test_run_with_a_config_runs_the_deploy_checks(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        check: FailingCheckModule,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(
            "loom.streaming.bytewax.runner._prepare_run",
            lambda plan, **kwargs: SimpleNamespace(dataflow=Dataflow("t"), shutdown=lambda: None),
        )
        monkeypatch.setattr("loom.streaming.bytewax.runner.cli_main", lambda *_a, **_kw: None)
        config = ConfigContext.from_dict(_config(check))

        runner = StreamingRunner()

        with pytest.raises(DeployCheckError, match=check.check_id):
            runner.run(flow=bytewax_stream_flow, config=config, environment="production")

    def test_run_with_a_config_runs_the_check_sets_it_is_given(
        self, bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult]
    ) -> None:
        config = ConfigContext.from_dict({"kafka": _KAFKA, "billing": {}})

        with pytest.raises(DeployCheckError, match=r"billing\.gateway\.E001"):
            StreamingRunner().run(
                flow=bytewax_stream_flow,
                config=config,
                environment="production",
                installed=ONLY_BILLING,
            )


class TestRunnerLoggerEnvironment:
    def test_the_logger_takes_the_environment_of_the_runner(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        config = {"kafka": _KAFKA, "observability": {"log": {"format": "json", "level": "INFO"}}}

        StreamingRunner.from_dict(bytewax_stream_flow, config, environment="test")
        logging.getLogger("tests.streaming").warning("streaming.check_done")

        records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        written = next(r for r in records if r["message"] == "streaming.check_done")
        assert written["deployment.environment.name"] == "test"


class TestRuntimeOverrideVariable:
    def test_an_override_variable_reaches_the_runtime(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        path = tmp_path / "streaming.yaml"
        path.write_text(yaml.safe_dump({"kafka": _KAFKA}), encoding="utf-8")
        monkeypatch.setenv("LOOM__STREAMING__RUNTIME__WORKERS_PER_PROCESS", "3")

        runner = StreamingRunner.from_yaml(
            bytewax_stream_flow, str(path), environment="development"
        )

        assert runner._runtime.workers_per_process == 3


class TestConfigDirectoryOverlay:
    def test_a_config_directory_layers_the_overlay_of_the_environment(
        self, bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult], tmp_path: Path
    ) -> None:
        base = {"kafka": _KAFKA, "streaming": {"runtime": {"workers_per_process": 1}}}
        (tmp_path / "base.yaml").write_text(yaml.safe_dump(base), encoding="utf-8")
        overlay = {"streaming": {"runtime": {"workers_per_process": 4}}}
        (tmp_path / "development.yaml").write_text(yaml.safe_dump(overlay), encoding="utf-8")

        runner = StreamingRunner.from_yaml(
            bytewax_stream_flow, str(tmp_path), environment="development"
        )

        assert runner._runtime.workers_per_process == 4
