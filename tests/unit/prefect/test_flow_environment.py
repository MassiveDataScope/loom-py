"""Prefect flows take their environment from the central resolver.

The flow parameter ``env`` and the keys of a flow YAML's ``environments``
block are :class:`~loom.core.environment.Environment` values. A run resolves the
process environment (``LOOM_ENV``, else production); its ``env`` parameter
only confirms it, so a run cannot move a worker to another environment. A
deployment records the environment it was deployed for; an unknown value or
key fails.
"""

from __future__ import annotations

import sys
import textwrap
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
import yaml

from loom.core.checks import DeployCheckError
from loom.core.config.errors import ConfigError
from loom.core.environment import Environment
from loom.core.environment_variables import ENVIRONMENT_VARIABLE
from loom.prefect import backfill_flow, deploy_flow, etl_flow, maintenance_flow
from loom.prefect._flow_yaml import extract_pool_config
from loom.prefect._meta import FlowIdentity
from loom.prefect.flow import _maintenance
from loom.prefect.flow._signature import synthesise_flow_signature
from loom.prefect.notify import NotifyEvent
from tests.helpers.deploy_checks import (
    APP_WITH_AN_UNKNOWN_GROUP,
    UNKNOWN_GROUP_WARNING,
    write_failing_check_module,
)
from tests.helpers.loggers import CapturedLog
from tests.unit.prefect.doubles import (
    AcmeMaintenance,
    AcmeMaintenanceParams,
    AcmeSampleParams,
    AcmeWindowPipeline,
)

_SOURCE_FILE = "/app/src/flows/env_orders.py"


_FLOW_YAML = textwrap.dedent(
    """\
    params: {}
    environments:
      production:
        work_pool: loom-fargate
      staging:
        work_pool: loom-staging
    """
)
_WINDOW = {
    "updated_at_from": datetime(2024, 1, 1, tzinfo=UTC),
    "updated_at_to": datetime(2024, 1, 2, tzinfo=UTC),
}


def _flow_yaml(tmp_path: Path, text: str = _FLOW_YAML) -> str:
    path = tmp_path / "flow.yaml"
    path.write_text(text, encoding="utf-8")
    return str(path)


def _etl(tmp_path: Path) -> Any:
    return etl_flow(
        name="env-orders",
        pipeline=AcmeWindowPipeline,
        params_type=AcmeSampleParams,
        config_path=_flow_yaml(tmp_path),
        source_file=_SOURCE_FILE,
    )


class TestFlowParameter:
    def test_env_defaults_to_none_so_the_resolver_decides(self) -> None:
        signature = synthesise_flow_signature(AcmeSampleParams)

        assert signature.parameters["env"].default is None

    @pytest.mark.parametrize("declared", [{}, {"env": "local"}], ids=["declared0", "declared1"])
    def test_the_notified_environment_is_the_process_one(
        self, monkeypatch: pytest.MonkeyPatch, declared: dict[str, str]
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "staging")

        event = NotifyEvent.from_run(
            FlowIdentity.named("orders"), SimpleNamespace(parameters=declared), "Failed"
        )
        assert event.env == "staging"


class TestEnvironmentsBlock:
    def test_keys_become_environments(self) -> None:
        pools = extract_pool_config({"environments": {"production": {"work_pool": "p"}}})

        assert list(pools) == [Environment.PRODUCTION]
        assert all(isinstance(key, Environment) for key in pools)

    def test_an_unknown_key_fails_naming_it(self) -> None:
        with pytest.raises(ConfigError, match="'live'"):
            extract_pool_config({"environments": {"live": {"work_pool": "p"}}})

    @pytest.mark.parametrize(
        "environments",
        [1, ["production"], "production", 0, False, [], ""],
        ids=["int", "list", "text", "zero", "false", "empty-list", "empty-text"],
    )
    def test_environments_that_is_not_a_mapping_is_refused(self, environments: object) -> None:
        raw_cfg = {"environments": environments}

        with pytest.raises(ConfigError, match="environments must be a mapping"):
            extract_pool_config(raw_cfg)

    @pytest.mark.parametrize("settings", [1, ["p"], "p"], ids=["int", "list", "text"])
    def test_an_environment_whose_settings_are_not_a_mapping_is_refused(
        self, settings: object
    ) -> None:
        raw_cfg = {"environments": {"production": settings}}

        with pytest.raises(ConfigError, match="'production' must be a mapping"):
            extract_pool_config(raw_cfg)

    def test_an_environment_without_settings_is_accepted(self) -> None:
        assert extract_pool_config({"environments": {"production": None}}) == {}

    def test_two_keys_naming_one_environment_are_refused(self) -> None:
        pools = {"dev": {"work_pool": "a"}, "development": {"work_pool": "b"}}

        with pytest.raises(ConfigError, match="'development' twice"):
            extract_pool_config({"environments": pools})

    def test_a_flow_yaml_with_an_unknown_key_fails_at_build(self, tmp_path: Path) -> None:
        text = "params: {}\nenvironments:\n  live:\n    work_pool: p\n"
        path = _flow_yaml(tmp_path, text)

        with pytest.raises(ConfigError, match="'live'"):
            etl_flow(
                name="env-orders",
                pipeline=AcmeWindowPipeline,
                params_type=AcmeSampleParams,
                config_path=path,
                source_file=_SOURCE_FILE,
            )


class TestRuns:
    def test_an_etl_run_hands_its_environment_to_the_runner(
        self, tmp_path: Path, from_yaml: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "staging")

        _etl(tmp_path).fn(env="staging", **_WINDOW)

        assert from_yaml.call_args.kwargs["environment"] is Environment.STAGING

    def test_a_run_parameter_cannot_move_the_process_to_another_environment(
        self, tmp_path: Path, from_yaml: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")
        flow = _etl(tmp_path)

        with pytest.raises(ConfigError, match="'local'.*'production'"):
            flow.fn(env="local", **_WINDOW)

        from_yaml.assert_not_called()

    def test_without_env_the_run_takes_the_selector_variable(
        self, tmp_path: Path, from_yaml: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "local")

        _etl(tmp_path).fn(**_WINDOW)

        assert from_yaml.call_args.kwargs["environment"] is Environment.LOCAL

    def test_an_unknown_env_fails_the_run(self, tmp_path: Path, from_yaml: MagicMock) -> None:
        flow = _etl(tmp_path)

        with pytest.raises(ConfigError, match="'live'"):
            flow.fn(env="live", **_WINDOW)

    def test_a_backfill_slice_hands_its_environment_to_the_runner(
        self, tmp_path: Path, from_yaml: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        flow = backfill_flow(
            name="env-backfill",
            pipeline=AcmeWindowPipeline,
            params_type=AcmeSampleParams,
            config_path=_flow_yaml(tmp_path),
            source_file=_SOURCE_FILE,
            per_chunk_processes=["AcmeWindowStagingProcess"],
            finalize_processes=["AcmeWindowStagingProcess"],
            window_start_field="updated_at_from",
            window_end_field="updated_at_to",
            chunk="day",
        )

        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")

        flow.fn(env="production", **_WINDOW)

        environments = {call.kwargs["environment"] for call in from_yaml.call_args_list}
        assert environments == {Environment.PRODUCTION}

    def test_a_backfill_run_whose_env_differs_from_the_worker_fails(
        self, tmp_path: Path, from_yaml: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")
        flow = backfill_flow(
            name="env-backfill-mismatch",
            pipeline=AcmeWindowPipeline,
            params_type=AcmeSampleParams,
            config_path=_flow_yaml(tmp_path),
            source_file=_SOURCE_FILE,
            per_chunk_processes=["AcmeWindowStagingProcess"],
            finalize_processes=["AcmeWindowStagingProcess"],
            window_start_field="updated_at_from",
            window_end_field="updated_at_to",
            chunk="day",
        )

        with pytest.raises(ConfigError, match="'staging'.*'production'"):
            flow.fn(env="staging", **_WINDOW)

        from_yaml.assert_not_called()

    def test_a_maintenance_run_whose_env_differs_from_the_worker_fails(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        load_context = MagicMock()
        monkeypatch.setattr(_maintenance.ETLConfig, "from_yaml", load_context)
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")
        flow = maintenance_flow(
            name="env-maintenance-mismatch",
            step=AcmeMaintenance,
            params_type=AcmeMaintenanceParams,
            config_path=_flow_yaml(tmp_path),
            source_file=_SOURCE_FILE,
        )

        with pytest.raises(ConfigError, match="'local'.*'production'"):
            flow.fn(env="local")

        load_context.assert_not_called()

    def test_a_deployed_maintenance_run_checks_its_layered_storage_config(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        check = write_failing_check_module(tmp_path)
        monkeypatch.syspath_prepend(str(check.directory))
        area, key = check.trigger.split(".")
        storage = tmp_path / "storage"
        storage.mkdir()
        base = {
            "storage": {"defaults": {"table_path": {"uri": str(tmp_path / "lake")}}},
            "checks": check.checks_section(),
        }
        (storage / "base.yaml").write_text(yaml.safe_dump(base), encoding="utf-8")
        overlay = {area: {key: True}}
        (storage / "production.yaml").write_text(yaml.safe_dump(overlay), encoding="utf-8")
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")
        flow = maintenance_flow(
            name="env-maintenance",
            step=AcmeMaintenance,
            params_type=AcmeMaintenanceParams,
            config_path=_flow_yaml(tmp_path),
            source_file=_SOURCE_FILE,
            storage_config_path=str(storage),
        )

        with pytest.raises(DeployCheckError, match=check.check_id):
            flow.fn(env="production")

    def test_a_deployed_maintenance_run_warns_of_an_entry_point_group_nothing_provides(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        storage = tmp_path / "storage.yaml"
        document = {
            "storage": {"defaults": {"table_path": {"uri": str(tmp_path / "lake")}}},
            "app": APP_WITH_AN_UNKNOWN_GROUP,
        }
        storage.write_text(yaml.safe_dump(document), encoding="utf-8")
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")
        flow = maintenance_flow(
            name="env-maintenance",
            step=AcmeMaintenance,
            params_type=AcmeMaintenanceParams,
            config_path=_flow_yaml(tmp_path),
            source_file=_SOURCE_FILE,
            storage_config_path=str(storage),
        )

        flow.fn(env="production")

        assert CapturedLog(caplog, "loom.core.checks").entries == [UNKNOWN_GROUP_WARNING]


class TestDeployments:
    @staticmethod
    def _exposed_flow(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Any, MagicMock]:
        flow = _etl(tmp_path)
        module = ModuleType("flows.env_orders")
        module.__file__ = _SOURCE_FILE
        module.env_orders = flow  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, module.__name__, module)
        sourced = MagicMock()
        sourced.deploy = MagicMock(return_value="deployment-id")
        flow.from_source = MagicMock(return_value=sourced)
        return flow, sourced.deploy

    def _deploy(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **kwargs: Any) -> MagicMock:
        flow, deploy = self._exposed_flow(tmp_path, monkeypatch)
        deploy_flow(flow, **kwargs)
        return deploy

    def test_without_env_the_selector_variable_picks_the_pool(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "staging")

        deploy = self._deploy(tmp_path, monkeypatch)

        assert deploy.call_args.kwargs["work_pool_name"] == "loom-staging"

    def test_the_deployment_records_its_environment(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        deploy = self._deploy(tmp_path, monkeypatch, env="production")

        assert deploy.call_args.kwargs["parameters"]["env"] == "production"

    def test_an_abbreviated_env_is_recorded_by_its_full_name(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        deploy = self._deploy(tmp_path, monkeypatch, env="prod")

        assert deploy.call_args.kwargs["parameters"]["env"] == "production"

    def test_an_unknown_env_fails_the_deployment(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        flow, _ = self._exposed_flow(tmp_path, monkeypatch)

        with pytest.raises(ConfigError, match="'live'"):
            deploy_flow(flow, env="live")
