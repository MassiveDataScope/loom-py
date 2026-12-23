"""A caller's DI module cannot bind a key the framework owns.

The composition runs the caller's modules first and registers its own
services after them. The framework-owned keys are reserved: a module binding
one fails the composition at start-up with :class:`ReservedBindingError`, in
every entry point: the API and the worker alike. ``JobService`` stays the
caller's to override (``test_job_service``).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from loom.celery.runtime import CeleryRuntime
from loom.composition import AppConfig, Application, Project
from loom.composition.errors import CompositionErrorCode, ReservedBindingError
from loom.core.authz.elevation import ElevationSink
from loom.core.bootstrap import BootstrapError
from loom.core.config import ConfigContext
from loom.core.di.container import BindingKey, LoomContainer
from loom.core.di.scope import Scope
from loom.core.engine.executor import UseCaseExecutor
from loom.core.observability.observability import Observability
from loom.core.stores.catalog import StoreCatalog, StoreKey
from loom.core.stores.repository import RepositoryBuilder
from loom.core.stores.sql import CallerBoundSql, SqlQueryService
from loom.core.use_case.invoker import ApplicationInvoker
from loom.core.use_case.registry import UseCaseRegistry
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.stores.mongo.uow import MongoSessions
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.helpers.composition import (
    ExecutorCommits,
    ProjectFactory,
    WithOverrides,
    composition_project,
)
from tests.helpers.jobs import BROKER

_RESERVED: list[BindingKey] = [
    SessionManager,
    SqlQueryService,
    CallerBoundSql,
    Observability,
    StoreCatalog,
    ElevationSink,
    UseCaseExecutor,
    UseCaseRegistry,
    ApplicationInvoker,
]
_IDS = [key.__name__ for key in _RESERVED if isinstance(key, type)]


@dataclass(frozen=True, slots=True)
class _Binds:
    key: BindingKey

    def __call__(self, container: LoomContainer) -> None:
        container.register(self.key, object, scope=Scope.APPLICATION)


def _worker(tmp_path: Path, module: Callable[[LoomContainer], None]) -> Application:
    project = composition_project(
        ConfigContext.from_dict(
            {
                "celery": BROKER,
                "stores": {"ledger": {"backend": "mongo", "url": "mongodb://ledger"}},
            }
        ),
        app=make(AppConfig, name="worker"),
        code_path=tmp_path,
        config_root=tmp_path,
    )
    return project.compose(WithOverrides(CeleryRuntime(), module))


class TestCallerOverrides:
    def _assert_reserved(self, error: ReservedBindingError, key: BindingKey) -> None:
        assert error.key is key
        assert error.issue.code is CompositionErrorCode.RESERVED_BINDING
        assert error.issue.field == getattr(key, "__qualname__", None)
        assert str(error) == error.issue.message

    @pytest.mark.parametrize("key", _RESERVED, ids=_IDS)
    def test_the_api_refuses_a_module_binding_a_reserved_key(
        self, fixture_project: ProjectFactory, key: BindingKey
    ) -> None:
        project = fixture_project()
        adapter = FastAPIRuntime()
        module = make(_Binds, key=key)
        loaded = Project.load(project, environment="test")
        runtime = WithOverrides(adapter, module)
        with pytest.raises(ReservedBindingError) as caught:
            loaded.compose(runtime)

        self._assert_reserved(caught.value, key)

    @pytest.mark.parametrize("key", _RESERVED, ids=_IDS)
    def test_the_worker_refuses_a_module_binding_a_reserved_key(
        self, tmp_path: Path, key: BindingKey
    ) -> None:
        module = make(_Binds, key=key)
        with pytest.raises(ReservedBindingError) as caught:
            _worker(tmp_path, module)

        self._assert_reserved(caught.value, key)

    @pytest.mark.parametrize(
        "key",
        [MongoSessions, (MongoSessions, StoreKey("ledger")), (SessionManager, StoreKey("ledger"))],
        ids=["MongoSessions", "MongoSessions-ledger", "SessionManager-ledger"],
    )
    def test_a_module_binding_the_sessions_of_any_store_is_refused(
        self, tmp_path: Path, key: BindingKey
    ) -> None:
        module = make(_Binds, key=key)
        with pytest.raises(ReservedBindingError) as caught:
            _worker(tmp_path, module)

        assert caught.value.key == key

    def test_the_error_is_a_bootstrap_error_naming_the_key(self, tmp_path: Path) -> None:
        module = make(_Binds, key=SqlQueryService)
        with pytest.raises(BootstrapError, match="SqlQueryService"):
            _worker(tmp_path, module)

    def test_the_composition_registers_one_session_manager_for_repositories(
        self,
        fixture_project: ProjectFactory,
    ) -> None:
        application = Project.load(fixture_project(), environment="test").compose(FastAPIRuntime())
        container = application.kernel.container

        manager = container.resolve(SessionManager)
        factory: Any = ExecutorCommits.of(application).uow_factory()
        assert factory._session_manager is manager
        assert container.resolve(RepositoryBuilder).session_manager is manager
