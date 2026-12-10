"""``bootstrap_worker`` resolves the environment like ``create_app`` does.

A worker loads ``base.yaml`` plus the overlay of its environment from a config
directory, runs the deploy checks in production and staging except the REST
ones (a worker serves no HTTP), and registers the environment in its container.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

import loom.rest.checks as rest_checks
from loom.celery.auto import create_app
from loom.celery.bootstrap import bootstrap_worker
from loom.core.checks import DeployCheckError
from loom.core.config.checks import EMBEDDED_PASSWORD_CHECK
from loom.core.config.errors import ConfigError
from loom.core.environment import Environment
from loom.core.environment_variables import ENVIRONMENT_VARIABLE
from tests.helpers.deploy_checks import ONLY_BILLING
from tests.helpers.loggers import CapturedLog

_CELERY = {
    "broker_url": "memory://",
    "result_backend": "cache+memory://",
    "task_always_eager": True,
}


def _write(path: Path, document: dict[str, object]) -> str:
    document.setdefault("app", {"name": "worker"})
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return str(path)


class TestBootstrapEnvironment:
    def test_the_overlay_of_the_environment_overrides_the_base(self, tmp_path: Path) -> None:
        _write(tmp_path / "base.yaml", {"celery": _CELERY})
        _write(tmp_path / "staging.yaml", {"celery": {"broker_url": "memory://staging"}})

        result = bootstrap_worker(config_dir=str(tmp_path), environment="staging")

        assert result.celery_app.conf.broker_url == "memory://staging"

    def test_the_environment_is_registered_in_the_container(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config = _write(tmp_path / "worker.yaml", {"celery": _CELERY})
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "development")

        result = bootstrap_worker(config)

        assert result.container.resolve(Environment) is Environment.DEVELOPMENT

    def test_a_deployed_worker_runs_the_deploy_checks_but_not_the_rest_ones(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        config = _write(
            tmp_path / "worker.yaml",
            {
                "app": {"name": "worker"},
                "celery": _CELERY,
                "acme": {"url": "postgresql://user:hunter2@db/app"},
            },
        )

        with caplog.at_level(logging.WARNING, logger="loom.core.checks"):
            bootstrap_worker(config, environment="production")

        messages = CapturedLog(caplog).rendered_text
        assert EMBEDDED_PASSWORD_CHECK in messages
        assert rest_checks.AUTHENTICATION_CHECK not in messages
        assert rest_checks.SCHEMA_CHECK not in messages

    @pytest.mark.parametrize(
        "build", [bootstrap_worker, create_app], ids=["bootstrap_worker", "create_app"]
    )
    def test_a_deployed_worker_runs_the_check_sets_it_is_given(
        self, tmp_path: Path, build: Callable[..., object]
    ) -> None:
        config = _write(tmp_path / "worker.yaml", {"celery": _CELERY, "billing": {}})

        with pytest.raises(DeployCheckError, match=r"billing\.gateway\.E001"):
            build(config, environment="production", installed=ONLY_BILLING)

    def test_files_and_a_directory_together_are_refused(self, tmp_path: Path) -> None:
        config = _write(tmp_path / "base.yaml", {"celery": _CELERY})

        with pytest.raises(ConfigError, match="config_dir"):
            bootstrap_worker(config, config_dir=str(tmp_path))

    def test_a_removed_logger_key_stops_the_worker(self, tmp_path: Path) -> None:
        observability = {"log": {"environment": "dev"}}
        config = _write(
            tmp_path / "worker.yaml", {"celery": _CELERY, "observability": observability}
        )

        with pytest.raises(ConfigError, match="environment"):
            bootstrap_worker(config, environment="development")

    def test_an_override_variable_reaches_the_worker(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config = _write(tmp_path / "worker.yaml", {"celery": _CELERY})
        monkeypatch.setenv("LOOM__CELERY__BROKER_URL", "memory://overridden")

        result = bootstrap_worker(config, environment="development")

        assert result.celery_app.conf.broker_url == "memory://overridden"
