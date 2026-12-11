"""``CeleryRuntime`` composes the worker on the shared, transport-neutral recipe (US4, T026)."""

from __future__ import annotations

from typing import Any

import pytest
from celery import Celery

from loom.ai.abc import AgentHandle, McpHandle
from loom.celery.constants import TASK_CALLBACK_ERROR_PREFIX, TASK_CALLBACK_PREFIX
from loom.celery.runtime import CeleryRuntime
from loom.composition import (
    Application,
    CompositionErrorCode,
    CompositionStateError,
    Project,
    Recipe,
)
from loom.core.checks import CheckScope
from loom.core.config import ConfigError
from loom.core.job.callback import JobCallback
from loom.core.job.envelope import JobEnvelope
from loom.core.job.event import JobEvent, JobKey
from loom.core.job.service import JobService
from loom.core.stores import WORKER_PROFILE
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.sql import CallerBoundSql, SqlQueryService
from loom.core.use_case import Agent, Mcp
from loom.core.use_case.use_case import UseCase
from tests.helpers import acme_callbacks
from tests.helpers.acme_callbacks import AcmePingCallback
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.cache import CLOSING_MEMORY_CACHE, ClosingMemoryCache
from tests.helpers.composition import SERIALIZED_BACKEND
from tests.helpers.loggers import CapturedLog
from tests.helpers.package_writer import ScanPackage
from tests.unit.celery_bootstrap.doubles import LookupUseCase, PingJob, SecondJob, WorkerProject

_SQLITE = "sqlite+aiosqlite:///:memory:"


class _OtherCallback(JobCallback):
    pass


class _TriageUseCase(UseCase[object, object]):
    async def execute(self, triage: AgentHandle[dict] = Agent("triage")) -> object:
        return triage


class _KnowledgeUseCase(UseCase[object, object]):
    async def execute(self, gateway: McpHandle = Mcp("knowledge", include=["search_*"])) -> object:
        return gateway


class TestBackendRule:
    """The default store backend rule; the rest of it (no default store, sink stores only, a
    retired key) is pinned by ``test_bootstrap_database``."""

    def default_backend(self, project: Project, recipe: Recipe) -> str:
        """Read the backend the composition builds the default store with."""
        return project.catalog.resolve_plugin(
            DEFAULT_STORE, default=recipe.default_store_plugin
        ).name

    @pytest.mark.parametrize("backend", ["none", "mongo", "dynamodb"])
    def test_an_explicit_backend_wins_over_the_database_section(
        self, worker_project: WorkerProject, backend: str
    ) -> None:
        config = {"stores": {"default": {"backend": backend, "url": _SQLITE}}}

        project = worker_project(config)
        recipe = CeleryRuntime(jobs=[PingJob]).recipe(project)

        assert self.default_backend(project, recipe) == backend

    def test_a_database_url_without_backend_serves_sqlalchemy(
        self, worker_project: WorkerProject
    ) -> None:
        stores = {"default": {"backend": "sqlalchemy", "url": _SQLITE}}
        project = worker_project({"stores": stores})
        recipe = CeleryRuntime(jobs=[PingJob]).recipe(project)

        assert self.default_backend(project, recipe) == "sqlalchemy"

    def test_credentials_without_url_are_the_workers_own_section_decoded_strictly(
        self, worker_project: WorkerProject
    ) -> None:
        project = worker_project(
            {"stores": {"default": {"backend": "sqlalchemy", "username": "app"}}}
        )

        recipe = CeleryRuntime(jobs=[PingJob]).recipe(project)

        assert self.default_backend(project, recipe) == "sqlalchemy"
        adapter = CeleryRuntime(jobs=[PingJob])
        with pytest.raises(ConfigError, match="url"):
            project.compose(adapter)


class TestRecipe:
    def test_the_worker_declares_its_profile_checks_and_no_agents(
        self, worker_project: WorkerProject
    ) -> None:
        recipe = CeleryRuntime(jobs=[PingJob]).recipe(worker_project({}))

        assert recipe.profile is WORKER_PROFILE
        assert recipe.check_scope == CheckScope.without_rest()
        assert recipe.agents is False

    def test_every_scanned_job_and_use_case_is_composed(
        self, scanned_package: ScanPackage, worker_project: WorkerProject
    ) -> None:
        project = worker_project({}, scanned_package(PingJob, SecondJob, LookupUseCase))

        recipe = CeleryRuntime(jobs=[PingJob]).recipe(project)

        assert (recipe.discovered.use_cases, recipe.discovered.jobs) == (
            (LookupUseCase,),
            (PingJob, SecondJob),
        )

    def test_the_discovered_callbacks_reach_the_recipe_as_graph_roots(
        self, worker_project: WorkerProject
    ) -> None:
        adapter = CeleryRuntime(jobs=[PingJob])

        recipe = adapter.recipe(worker_project({}, acme_callbacks.MODULE))

        assert AcmePingCallback in recipe.discovered.callbacks
        assert AcmePingCallback not in recipe.discovered.use_cases

    def test_the_metrics_reach_the_recipe(self, worker_project: WorkerProject) -> None:
        observer: Any = object()

        recipe = CeleryRuntime(jobs=[PingJob], execution_observer=observer).recipe(
            worker_project({})
        )

        assert recipe.execution_observer is observer

    def test_a_second_recipe_on_the_same_runtime_is_refused(
        self, worker_project: WorkerProject
    ) -> None:
        adapter = CeleryRuntime(jobs=[PingJob])
        adapter.recipe(worker_project({}))

        project = worker_project({})
        with pytest.raises(
            CompositionStateError, match="one runtime instance composes one application"
        ) as raised:
            adapter.recipe(project)
        assert raised.value.issue.code is CompositionErrorCode.RUNTIME_ALREADY_COMPOSED

    def test_mount_before_recipe_is_refused(self) -> None:
        adapter = CeleryRuntime(jobs=[PingJob])
        application: Any = object()

        with pytest.raises(CompositionStateError, match="CeleryRuntime.mount .* call recipe first"):
            adapter.mount(application)

    def test_a_failed_recipe_can_be_retried(self, worker_project: WorkerProject) -> None:
        adapter = CeleryRuntime(jobs=[PingJob])
        project = worker_project({"celery": {"broker_url": 5}})
        with pytest.raises(ConfigError):
            adapter.recipe(project)

        assert adapter.recipe(worker_project({})).profile is WORKER_PROFILE


class TestBind:
    def test_bind_returns_a_celery_app_with_jobs_and_discovered_callbacks(
        self, worker_project: WorkerProject
    ) -> None:
        adapter = CeleryRuntime(jobs=[PingJob])

        app = adapter.mount(worker_project({}, acme_callbacks.MODULE).compose(adapter))

        assert isinstance(app, Celery)
        assert JobEnvelope.wire_name_for(PingJob) in app.tasks
        assert f"{TASK_CALLBACK_PREFIX}.{AcmePingCallback.__qualname__}" in app.tasks
        assert f"{TASK_CALLBACK_ERROR_PREFIX}.{AcmePingCallback.__qualname__}" in app.tasks

    def test_bind_logs_one_policy_line_for_all_its_jobs_as_celery(
        self, worker_project: WorkerProject, caplog: pytest.LogCaptureFixture
    ) -> None:
        adapter = CeleryRuntime(jobs=[PingJob, SecondJob])

        adapter.mount(worker_project({}).compose(adapter))

        (line,) = CapturedLog(caplog).named(JobEvent.RETRY_POLICIES_DESCRIBED)
        policies = line[JobKey.RETRY_POLICIES]
        assert [policy.split(":")[0] for policy in policies] == [
            PingJob.__qualname__,
            SecondJob.__qualname__,
        ]
        assert "max_attempts=3" in policies[0]

    def test_mount_without_recipe_is_refused(self, worker_project: WorkerProject) -> None:
        adapter = CeleryRuntime(jobs=[PingJob])
        application = worker_project({}).compose(adapter)

        unbound = CeleryRuntime(jobs=[PingJob])
        with pytest.raises(RuntimeError, match="recipe"):
            unbound.mount(application)

    def test_an_ai_section_is_ignored(self, worker_project: WorkerProject) -> None:
        adapter = CeleryRuntime(jobs=[PingJob])

        application = worker_project({"ai": {"agents": {}}}).compose(adapter)

        assert application.ai.agent_host is None


class TestServices:
    def test_the_job_service_dispatches_the_discovered_callbacks_and_refuses_others(
        self, worker_project: WorkerProject
    ) -> None:
        adapter = CeleryRuntime(jobs=[PingJob])
        container = worker_project({}, acme_callbacks.MODULE).compose(adapter).kernel.container
        service = container.resolve(JobService)

        service.dispatch_after_commit(PingJob, on_success=AcmePingCallback)
        with pytest.raises(ValueError, match="_OtherCallback was not discovered"):
            service.dispatch_after_commit(PingJob, on_success=_OtherCallback)

    def test_job_and_sql_services_are_resolvable(self, worker_project: WorkerProject) -> None:
        adapter = CeleryRuntime(jobs=[PingJob])

        container = worker_project({}).compose(adapter).kernel.container

        assert container.resolve(JobService) is not None
        assert isinstance(container.resolve(SqlQueryService), SqlQueryService)
        assert isinstance(container.resolve(CallerBoundSql), CallerBoundSql)

    async def test_the_cache_gateways_close_when_the_worker_closes(
        self, worker_project: WorkerProject, closing_caches: list[ClosingMemoryCache]
    ) -> None:
        backend = {**SERIALIZED_BACKEND, "cache": CLOSING_MEMORY_CACHE}
        config = {"cache": {"aiocache_config": {"default": backend}}}
        application = worker_project(config).compose(CeleryRuntime(jobs=[PingJob]))

        async with application.running():
            assert [cache.close_calls for cache in closing_caches] == [0]

        assert [cache.close_calls for cache in closing_caches] == [1]


class TestAwsClientsLifecycle:
    async def test_the_parent_check_builds_no_further_aws_client_and_calls_none(
        self, dynamodb_worker: Application, island: FakeAwsIsland
    ) -> None:
        composed = len(island.built)

        await dynamodb_worker.check()

        assert len(island.built) == composed
        assert all(client.method_calls == [] for client in island.created)

    async def test_a_worker_without_aws_builds_no_client_across_check_and_close(
        self, worker_project: WorkerProject, island: FakeAwsIsland
    ) -> None:
        application = worker_project({}).compose(CeleryRuntime(jobs=[PingJob]))

        await application.check()
        async with application.running(check=False):
            pass

        assert island.built == []

    async def test_running_the_application_releases_the_aws_clients_on_exit(
        self, dynamodb_worker: Application, island: FakeAwsIsland
    ) -> None:
        async with dynamodb_worker.running():
            assert [client.close.call_count for client in island.created] == [0]

        assert [client.close.call_count for client in island.created] == [1]
