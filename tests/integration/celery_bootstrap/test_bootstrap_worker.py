"""Integration tests for bootstrap_worker() (Piece 8)."""

from __future__ import annotations

import base64
import dataclasses
import secrets
from collections.abc import Callable
from pathlib import Path
from typing import Any, TextIO

import pytest
import yaml  # type: ignore[import-untyped]
from celery import Celery  # type: ignore[import-untyped]

from loom.ai.abc import AgentHandle, McpHandle
from loom.ai.errors import AgentCompilationError
from loom.celery.bootstrap import WorkerBootstrapResult, bootstrap_worker
from loom.core.checks import DeployCheckError
from loom.core.environment import Environment
from loom.core.job.envelope import JobEnvelope
from loom.core.job.job import Job
from loom.core.observability.config import ObservabilityConfig
from loom.core.observability.observability import Observability
from loom.core.stores.repository import CURSOR_SIGNING_CHECK
from loom.core.use_case import Agent, Mcp
from loom.core.use_case.use_case import UseCase
from tests.helpers.package_writer import scanned_package

# ---------------------------------------------------------------------------
# Jobs used in tests
# ---------------------------------------------------------------------------


class _DoubleSyncJob(Job[int]):
    """Simple sync job with no infrastructure dependencies."""

    __queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def execute(self, value: int = 0) -> int:
        return value * 2


class _UpperJob(Job[str]):
    """Sync job that upper-cases a string — no dependencies."""

    __queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def execute(self, text: str = "") -> str:
        return text.upper()


class _NotifyIncidentUseCase(UseCase[object, object]):
    """Declares an ``Agent()`` marker; no worker in this suite ever runs one."""

    async def execute(self, triage: AgentHandle[dict] = Agent("triage")) -> object:
        return triage


class _LookUpKnowledgeUseCase(UseCase[object, object]):
    """Declares an ``Mcp()`` marker; no worker in this suite ever runs one."""

    async def execute(self, gateway: McpHandle = Mcp("knowledge", include=["search_*"])) -> object:
        return gateway


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


_JOBS = scanned_package(_DoubleSyncJob, _UpperJob)


@pytest.fixture
def write_worker_config(tmp_path: Path) -> Callable[[str], str]:
    """Write a minimal eager worker YAML scanning the given package; return its path."""

    def write(package: str) -> str:
        cfg: dict[str, Any] = {
            "app": {"name": "worker", "packages": [package]},
            "celery": {
                "broker_url": "memory://",
                "result_backend": "cache+memory://",
                "task_always_eager": True,
            },
            "stores": {
                "default": {
                    "backend": "sqlalchemy",
                    "url": f"sqlite+aiosqlite:///{tmp_path / 'test_worker.db'}",
                }
            },
        }
        config_file = tmp_path / "worker.yaml"
        config_file.write_text(yaml.dump(cfg))
        return str(config_file)

    return write


@pytest.fixture
def worker_config(write_worker_config: Callable[[str], str]) -> str:
    """The minimal eager worker YAML scanning this module's jobs."""
    return write_worker_config(_JOBS)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestBootstrapWorkerResult:
    def test_returns_worker_bootstrap_result(self, worker_config: str) -> None:
        result = bootstrap_worker(worker_config, jobs=[_DoubleSyncJob])
        assert isinstance(result, WorkerBootstrapResult)

    def test_celery_app_is_celery_instance(self, worker_config: str) -> None:
        result = bootstrap_worker(worker_config, jobs=[_DoubleSyncJob])
        assert isinstance(result.celery_app, Celery)

    def test_celery_app_task_always_eager_is_set(self, worker_config: str) -> None:
        result = bootstrap_worker(worker_config, jobs=[_DoubleSyncJob])
        assert result.celery_app.conf.task_always_eager is True

    def test_result_is_frozen(self, worker_config: str) -> None:
        result = bootstrap_worker(worker_config, jobs=[_DoubleSyncJob])
        with pytest.raises((dataclasses.FrozenInstanceError, AttributeError)):
            from typing import Any as _Any

            cast_result: _Any = result
            cast_result.container = None

    def test_job_task_registered(self, worker_config: str) -> None:
        result = bootstrap_worker(worker_config, jobs=[_DoubleSyncJob])
        task_name = JobEnvelope.wire_name_for(_DoubleSyncJob)
        assert task_name in result.celery_app.tasks

    def test_multiple_jobs_all_registered(self, worker_config: str) -> None:
        result = bootstrap_worker(worker_config, jobs=[_DoubleSyncJob, _UpperJob])
        assert JobEnvelope.wire_name_for(_DoubleSyncJob) in result.celery_app.tasks
        assert JobEnvelope.wire_name_for(_UpperJob) in result.celery_app.tasks

    def test_celery_conf_has_json_serializer(self, worker_config: str) -> None:
        result = bootstrap_worker(worker_config, jobs=[_DoubleSyncJob])
        assert result.celery_app.conf.task_serializer == "json"
        assert result.celery_app.conf.result_serializer == "json"

    def test_bootstrap_worker_uses_top_level_observability_section(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        cfg: dict[str, Any] = {
            "app": {"name": "worker", "packages": [_JOBS]},
            "observability": {"log": {"enabled": False}},
            "celery": {
                "broker_url": "memory://",
                "result_backend": "cache+memory://",
                "task_always_eager": True,
            },
            "stores": {
                "default": {
                    "backend": "sqlalchemy",
                    "url": f"sqlite+aiosqlite:///{tmp_path / 'test_worker.db'}",
                },
                "settings": {
                    "cursors": {
                        "current_key_id": "k1",
                        "keys": {"k1": {"env": "CURSOR_KEY_WORKER"}},
                    }
                },
            },
            # A deployed worker with a database signs its cursors (loom.cursors.E001).
        }
        monkeypatch.setenv("CURSOR_KEY_WORKER", base64.b64encode(secrets.token_bytes(32)).decode())
        config_file = tmp_path / "worker_observability.yaml"
        config_file.write_text(yaml.dump(cfg))

        captured: dict[str, Any] = {}
        runtime = Observability.noop()

        def _fake_from_config(
            cls: type[Observability],
            config: ObservabilityConfig,
            *,
            environment: Environment,
            service_name: str | None = None,
            service_version: str | None = None,
            log_stream: TextIO | None = None,
        ) -> Observability:
            captured["config"] = config
            captured["environment"] = environment
            return runtime

        monkeypatch.setattr(
            Observability,
            "from_config",
            classmethod(_fake_from_config),
        )

        result = bootstrap_worker(str(config_file), jobs=[_DoubleSyncJob], environment="staging")
        assert isinstance(result, WorkerBootstrapResult)
        assert captured["config"].log.enabled is False
        assert captured["environment"] is Environment.STAGING

    def test_a_deployed_worker_with_a_database_and_unsigned_cursors_fails(
        self, tmp_path: Path
    ) -> None:
        cfg: dict[str, Any] = {
            "app": {"name": "worker", "packages": [_JOBS]},
            "celery": {"broker_url": "memory://", "result_backend": "cache+memory://"},
            "stores": {
                "default": {
                    "backend": "sqlalchemy",
                    "url": f"sqlite+aiosqlite:///{tmp_path / 'worker.db'}",
                },
                "settings": {"cursors": {"signing": "unsigned"}},
            },
        }
        config_file = tmp_path / "worker_unsigned.yaml"
        config_file.write_text(yaml.dump(cfg))

        with pytest.raises(DeployCheckError) as caught:
            bootstrap_worker(str(config_file), jobs=[_DoubleSyncJob], environment="production")

        assert [result.id for result in caught.value.results] == [CURSOR_SIGNING_CHECK]


class TestBootstrapWorkerTaskExecution:
    def test_sync_task_executes_with_task_always_eager(self, worker_config: str) -> None:
        """A registered sync task runs inline when task_always_eager is True.

        Primitive parameters (no ``Input()`` marker) must be passed via
        ``params``, not ``payload``.  ``payload`` is reserved for
        ``Input()`` command construction by the executor.
        """
        result = bootstrap_worker(worker_config, jobs=[_DoubleSyncJob])
        task_name = JobEnvelope.wire_name_for(_DoubleSyncJob)
        task = result.celery_app.tasks[task_name]

        eager_result = task.apply(kwargs={"params": {"value": 5}})
        assert eager_result.result == 10

    def test_second_sync_task_executes_correctly(self, worker_config: str) -> None:
        result = bootstrap_worker(worker_config, jobs=[_UpperJob])
        task_name = JobEnvelope.wire_name_for(_UpperJob)
        task = result.celery_app.tasks[task_name]

        eager_result = task.apply(kwargs={"params": {"text": "hello"}})
        assert eager_result.result == "HELLO"


class TestBootstrapWorkerRejectsAgentMarkers:
    """T402: a task worker never builds an AI runtime, so it refuses at start-up."""

    def test_a_use_case_declaring_agent_aborts_bootstrap(
        self, write_worker_config: Callable[[str], str]
    ) -> None:
        config = write_worker_config(scanned_package(_NotifyIncidentUseCase))
        with pytest.raises(AgentCompilationError) as excinfo:
            bootstrap_worker(config)

        message = str(excinfo.value)
        assert "_NotifyIncidentUseCase" in message
        assert "triage" in message


class TestBootstrapWorkerRejectsMcpMarkers:
    """H3: the sibling of ``TestBootstrapWorkerRejectsAgentMarkers``, but for ``Mcp()``.

    Pins ``bootstrap_worker``'s own call to ``_reject_mcp_markers`` (T402):
    the existing unit coverage of that helper never goes through
    ``bootstrap_worker`` itself, so deleting the call site left the suite
    green.
    """

    def test_a_use_case_declaring_mcp_aborts_bootstrap(
        self, write_worker_config: Callable[[str], str]
    ) -> None:
        config = write_worker_config(scanned_package(_LookUpKnowledgeUseCase))
        with pytest.raises(AgentCompilationError) as excinfo:
            bootstrap_worker(config)

        message = str(excinfo.value)
        assert "_LookUpKnowledgeUseCase" in message
        assert "gateway" in message
