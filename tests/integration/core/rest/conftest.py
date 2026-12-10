"""Configured applications and HTTP clients for REST integration tests."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from loom.composition import Project, Recipe
from loom.core.config import ConfigContext
from loom.core.di.container import LoomContainer
from loom.core.observability.observability import Observability
from loom.core.observability.protocol import LifecycleObserver
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, store_binding
from loom.core.stores.database import PoolConfig
from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.cursor import register_cursor_codec
from loom.core.stores.repository.registration import (
    RepositoryBindingSpec,
    RepositoryRegistration,
    RepositoryRegistrationModule,
)
from loom.http.asgi import TraceIdMiddleware
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.rest.model import RestInterface, RestRoute
from loom.stores.sqlalchemy.registry import SQLAlchemyRepositoryBuilder
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, reset_registry
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import HttpTestHarness, make
from tests.helpers.composition import WithOverrides, composition_project
from tests.helpers.persistence import open_session_manager_at
from tests.integration.core.rest.doubles import (
    FailingProductClient,
    ObservedClient,
    RestProject,
)
from tests.integration.core.rest.test_auto_interface_integration import AutoProduct
from tests.integration.fake_repo.product.fake import InMemoryProductRepository
from tests.integration.fake_repo.product.interface import ProductRestInterface
from tests.integration.fake_repo.product.model import Product
from tests.integration.support.logical_repo_fixtures import GetTaskViewUseCase, TaskView


class TaskViewInterface(RestInterface[TaskView]):
    prefix = "/task-views"
    routes = (make(RestRoute, use_case=GetTaskViewUseCase, method="GET", path="/{task_id}"),)


@pytest.fixture
def sqlite_rest_project(tmp_path: Path) -> RestProject:
    """Provide each REST client with an isolated SQLite project."""

    def project(signing: str | None) -> Project:
        settings = {"cursors": {"signing": signing}} if signing is not None else {}
        return composition_project(
            ConfigContext.from_dict(
                {
                    "app": {
                        "name": "rest-test",
                        "packages": [AutoProduct.__module__],
                        "job_service": "inline",
                    },
                    "stores": {
                        "default": {
                            "backend": "sqlalchemy",
                            "url": f"sqlite+aiosqlite:///{tmp_path / 'rest.sqlite'}",
                        },
                        "settings": settings,
                    },
                }
            )
        )

    return project


@pytest.fixture
async def auto_product_client(
    sqlite_rest_project: RestProject,
    request: pytest.FixtureRequest,
) -> AsyncIterator[AsyncClient]:
    """Serve auto CRUD against a schema managed for this fixture's lifetime."""

    project = sqlite_rest_project(getattr(request, "param", "ephemeral"))
    codec = CursorCodec.from_context(project.config)

    def bind_repository(container: LoomContainer) -> None:
        register_cursor_codec(container, codec)
        registration = make(
            RepositoryRegistration, model=AutoProduct, repository_type=SQLAlchemyRepository
        )

        def provide() -> SQLAlchemyRepository:
            sessions = container.resolve(store_binding(SessionManager, DEFAULT_STORE))
            compile_all(AutoProduct, metadata=sessions.metadata, store=DEFAULT_STORE)
            return SQLAlchemyRepository(sessions, AutoProduct, cursor_codec=codec)

        RepositoryBindingSpec.serving(registration).bind(container, provide)

    class HandWiredCrudRuntime(FastAPIRuntime):
        def recipe(self, project: Project) -> Recipe:
            return replace(
                super().recipe(project), connection_only=True, overrides=(bind_repository,)
            )

    reset_registry()
    try:
        runtime = HandWiredCrudRuntime()
        application = project.compose(runtime)
        app = runtime.mount(application)
        sessions = application.kernel.container.resolve(
            store_binding(SessionManager, DEFAULT_STORE)
        )

        async with application.running(check=False):
            async with sessions.engine.begin() as connection:
                await connection.run_sync(sessions.metadata.create_all)
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as http:
                yield http
    finally:
        reset_registry()


@pytest.fixture
async def logical_client(tmp_path: Path) -> AsyncIterator[AsyncClient]:
    """Serve the store's explicitly registered logical model for one fixture."""
    url = f"sqlite+aiosqlite:///{tmp_path / 'logical.sqlite'}"
    project = composition_project(
        ConfigContext.from_dict(
            {
                "app": {
                    "name": "logical-test",
                    "packages": [TaskViewInterface.__module__, TaskView.__module__],
                    "job_service": "inline",
                },
                "stores": {"default": {"backend": "sqlalchemy", "url": url}},
            }
        )
    )
    sessions = open_session_manager_at(url, pool=make(PoolConfig, pre_ping=False))
    try:
        repositories = RepositoryRegistrationModule.for_store(
            models=(),
            explicit_models=(TaskView,),
            builder=make(
                SQLAlchemyRepositoryBuilder,
                session_manager=sessions,
                cursor_codec=CursorCodec.disabled(),
            ),
            repository_type=SQLAlchemyRepository,
            store=DEFAULT_STORE,
        )
        runtime = WithOverrides(FastAPIRuntime(), repositories)
        application = project.compose(runtime)
        app = runtime.mount(application)
        async with (
            application.running(check=False),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http,
        ):
            yield http
    finally:
        await sessions.close()


class FailingReadProductRepository(InMemoryProductRepository):
    def __init__(self, error: Exception) -> None:
        super().__init__()
        self._error = error

    async def get_by_id(self, obj_id: int, profile: str = "default") -> Product | None:
        raise self._error


@pytest.fixture
def observed_client(installed: InstalledEntryPoints) -> ObservedClient:
    """Build a product client with trace IDs and an optional lifecycle observer."""

    def build(
        *,
        read_error: Exception | None = None,
        observer: LifecycleObserver | None = None,
    ) -> TestClient:
        observability = Observability([] if observer is None else [observer])
        harness = HttpTestHarness()
        repo = (
            InMemoryProductRepository()
            if read_error is None
            else FailingReadProductRepository(read_error)
        )
        harness.inject_repo(Product, repo)
        return harness.build_app(
            interfaces=[ProductRestInterface],
            observability=observability,
            middleware=[TraceIdMiddleware],
            installed=installed,
        )

    return build


@pytest.fixture
def product_client(installed: InstalledEntryPoints) -> TestClient:
    """A product API over an empty in-memory repository."""
    harness = HttpTestHarness()
    harness.inject_repo(Product, InMemoryProductRepository())
    return harness.build_app(interfaces=[ProductRestInterface], installed=installed)


@pytest.fixture
def failing_product_client(installed: InstalledEntryPoints) -> FailingProductClient:
    def build(method: str, error: Exception) -> TestClient:
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryProductRepository())
        harness.force_error(Product, method, error)
        return harness.build_app(interfaces=[ProductRestInterface], installed=installed)

    return build
