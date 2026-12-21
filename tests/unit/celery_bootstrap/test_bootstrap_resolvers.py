"""Tests for ``resolvers=`` and the built-in resolver defaults in ``bootstrap_worker``."""

from __future__ import annotations

from pathlib import Path

import pytest

from loom.celery.bootstrap import bootstrap_worker
from loom.core.config import ConfigError
from tests.helpers.aws_island import FakeAwsIsland
from tests.unit._resolver_stubs import MappingResolver

pytestmark = pytest.mark.usefixtures("clear_builtin_resolvers")


def _write_worker_yaml(tmp_path: Path, broker_url: str) -> str:
    path = tmp_path / "worker.yaml"
    path.write_text(
        "app:\n"
        "  name: worker\n"
        "secrets:\n"
        "  broker: {secretsmanager: /worker/broker}\n"
        "celery:\n"
        f"  broker_url: {broker_url}\n"
        "  result_backend: cache+memory://\n"
        "  task_always_eager: true\n"
        "stores:\n"
        "  default:\n"
        "    backend: sqlalchemy\n"
        "    url: sqlite+aiosqlite:///test.db\n",
        encoding="utf-8",
    )
    return str(path)


class TestBootstrapResolvers:
    def test_user_resolver_reaches_the_celery_app(self, tmp_path: Path) -> None:
        config_path = _write_worker_yaml(tmp_path, "${stub:broker}")

        result = bootstrap_worker(
            config_path,
            resolvers=[MappingResolver("stub", {"broker": "memory://"})],
        )

        assert result.celery_app.conf.broker_url == "memory://"

    def test_secrets_placeholder_without_boto3_names_the_extra(
        self, tmp_path: Path, absent_boto3: None
    ) -> None:
        config_path = _write_worker_yaml(tmp_path, "${secrets:broker}")

        with pytest.raises(ConfigError, match=r"loom-kernel\[aws\]"):
            bootstrap_worker(config_path)

    def test_no_aws_client_without_placeholders(
        self, tmp_path: Path, island: FakeAwsIsland
    ) -> None:
        config_path = _write_worker_yaml(tmp_path, "memory://")

        result = bootstrap_worker(config_path)

        assert result.celery_app.conf.broker_url == "memory://"
        assert island.sessions == []

    def test_user_secrets_resolver_wins_over_the_default(
        self, tmp_path: Path, absent_boto3: None
    ) -> None:
        config_path = _write_worker_yaml(tmp_path, "${secrets:broker}")

        result = bootstrap_worker(
            config_path,
            resolvers=[MappingResolver("secrets", {"broker": "memory://"})],
        )

        assert result.celery_app.conf.broker_url == "memory://"


class TestBootstrapWorkerDefaultConfig:
    def test_without_a_path_the_worker_loads_the_default_directory(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        directory = tmp_path / "config"
        directory.mkdir()
        written = Path(_write_worker_yaml(tmp_path, "memory://"))
        (directory / "base.yaml").write_bytes(written.read_bytes())
        monkeypatch.delenv("LOOM_CONFIG_DIR", raising=False)
        monkeypatch.chdir(tmp_path)

        result = bootstrap_worker()

        assert result.celery_app.conf.broker_url == "memory://"
