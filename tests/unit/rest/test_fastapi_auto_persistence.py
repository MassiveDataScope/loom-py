"""Persistence resolution in the auto-bootstrap REST app.

Backends are reached by name through the ``loom.stores.plugins`` entry
point group; these tests exercise the three loom registers, an injected one,
and the bootstrap steps around them.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any, ClassVar

import pytest

import loom.stores.sqlalchemy.plugin as sqlalchemy_backend_module
from loom.composition import Project
from loom.core.bootstrap.bootstrap import BootstrapError
from loom.core.config import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.model import BaseModel, ColumnField
from loom.core.stores import NullStorePlugin, StoreWiring
from loom.core.stores.catalog import MODELS_ONLY, StoreCapabilities, StoreSpec
from loom.core.stores.event import StoresKey
from loom.core.stores.profile import SERVER_PROFILE, StorePluginContext
from loom.rest.discovery import RestRoutes
from loom.rest.fastapi.auto import create_app
from loom.rest.fastapi.runtime import FastAPIRuntime
from loom.stores.dynamodb.uow import DynamoDBUnitOfWorkFactory
from loom.stores.mongo.uow import MongoUnitOfWorkFactory
from loom.stores.sqlalchemy.event import SqlalchemyEvent
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory
from tests.helpers.composition import composition_project, uow_factory
from tests.unit.rest._composition import SQLITE_STORE, dynamodb_store
from tests.unit.rest._fixture_app import UUID4_ID_FIELD, write_project

DiscoveryProject = Callable[[Mapping[str, object] | None, str], Project]

_DYNAMODB_STORE = dynamodb_store("products")
_MONGO_STORE = {"backend": "mongo", "url": "mongodb://localhost:27017", "database": "demo"}


class PersistenceNoneRecord(BaseModel):
    __tablename__ = "persistence_none_records_fixture"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


_MANUAL_INTERFACE = """
class ManualListing(RestInterface[PersistenceNoneRecord]):
    prefix = "/records"
    auto = True
    routes = (make(RestRoute, use_case=CreateUserUseCase, method="GET", path=""),)
"""

_ORPHAN_INTERFACE = """
class OrphanOnAnyBackend(RestInterface[PersistenceNoneRecord]):
    prefix = "/orphans"
    auto = True
"""


class TestBackendSelection:
    @pytest.mark.parametrize(
        ("store", "factory_type"),
        [
            pytest.param(None, SQLAlchemyUnitOfWorkFactory, id="default"),
            pytest.param(SQLITE_STORE, SQLAlchemyUnitOfWorkFactory, id="explicit"),
            pytest.param(_DYNAMODB_STORE, DynamoDBUnitOfWorkFactory, id="dynamodb"),
            pytest.param(_MONGO_STORE, MongoUnitOfWorkFactory, id="mongo"),
            pytest.param({"backend": "none"}, type(None), id="none"),
        ],
    )
    def test_selects_backend(
        self,
        discovery_project: DiscoveryProject,
        store: dict[str, object] | None,
        factory_type: type,
    ) -> None:
        app = discovery_project(store, _MANUAL_INTERFACE).compose(FastAPIRuntime())

        assert isinstance(uow_factory(app), factory_type)

    def test_unknown_backend_lists_registered_names(self, tmp_path: Path) -> None:
        config_path = write_project(
            tmp_path, store={"backend": "mongodb", "url": "sqlite+aiosqlite:///"}
        )

        with pytest.raises(ConfigError, match="Unknown store plugin 'mongodb'") as exc_info:
            create_app(config_path)

        message = str(exc_info.value)
        assert "sqlalchemy" in message
        assert "dynamodb" in message
        assert "none" in message


class TestStoreBoot:
    @pytest.mark.parametrize(
        ("store", "message"),
        [
            pytest.param(None, r"'sqlalchemy' backend needs stores\.default", id="sqlalchemy"),
            pytest.param({"backend": "dynamodb"}, "stores.default", id="dynamodb"),
            pytest.param({"backend": "mongo"}, "stores.default", id="mongo"),
        ],
    )
    def test_requires_its_config_section(
        self, tmp_path: Path, store: dict[str, object] | None, message: str
    ) -> None:
        config_path = write_project(tmp_path, store=store)

        with pytest.raises(ConfigError, match=message):
            create_app(config_path)

    def test_mongo_boots_without_a_database_section(self, tmp_path: Path) -> None:
        config_path = write_project(tmp_path, store=_MONGO_STORE, id_field=UUID4_ID_FIELD)

        assert create_app(config_path) is not None

    def test_rejects_an_autoincrement_key_naming_the_model(self, tmp_path: Path) -> None:
        config_path = write_project(tmp_path, store=_MONGO_STORE)

        with pytest.raises(BootstrapError, match="ConfigRecord.id"):
            create_app(config_path)


class TestNoneBoot:
    @pytest.mark.parametrize(
        "store",
        [
            pytest.param({"backend": "none"}, id="no-database-section"),
            pytest.param(
                {"backend": "none", "url": "postgresql+asyncpg://nobody@unreachable/nothing"},
                id="unusable-database-section",
            ),
        ],
    )
    def test_boots_regardless_of_the_database_section(
        self, tmp_path: Path, store: dict[str, object]
    ) -> None:
        config_path = write_project(tmp_path, store=store)

        assert create_app(config_path) is not None


class _RecordingBackend:
    """Record the build inputs and model preparation of a third-party backend."""

    name: ClassVar[str] = "recording"
    repository_type: ClassVar[type[Any] | None] = None
    events: ClassVar[list[tuple[str, tuple[type[BaseModel], ...]]]] = []
    contexts: ClassVar[list[StorePluginContext]] = []

    def capabilities(self, spec: StoreSpec) -> StoreCapabilities:
        del spec
        return MODELS_ONLY

    def build(
        self, ctx: ConfigContext, models: Sequence[type[BaseModel]], context: StorePluginContext
    ) -> StoreWiring:
        self.events.append(("build", tuple(models)))
        self.contexts.append(context)
        return replace(
            NullStorePlugin().build(ctx, models, context), prepare_models=self._prepare_models
        )

    def _prepare_models(self, models: Sequence[type[BaseModel]]) -> None:
        self.events.append(("prepare_models", tuple(models)))


class TestInjectedStorePlugin:
    def test_prepares_models_after_build(self, recording_store: type[_RecordingBackend]) -> None:
        (build, built), (prepare, prepared) = recording_store.events

        assert (build, prepare, built == prepared, [model.__name__ for model in built]) == (
            "build",
            "prepare_models",
            True,
            ["ConfigRecord"],
        )

    def test_uses_the_server_profile(self, recording_store: type[_RecordingBackend]) -> None:
        (context,) = recording_store.contexts

        assert (context.profile, context.pool_metrics) == (SERVER_PROFILE, None)


class TestDiscoverComponents:
    def test_discover_components_accepts_agents_only_result(self) -> None:
        project = composition_project(
            ConfigContext.from_dict({"app": {"name": "demo", "agents": ["agents/*.yaml"]}})
        )

        discovered = RestRoutes(project).components

        assert discovered.agent_specs == ("agents/*.yaml",)

    def test_discover_components_rejects_empty_result(self) -> None:
        project = composition_project(ConfigContext.from_dict({"app": {"name": "demo"}}))

        routes = RestRoutes(project)

        with pytest.raises(RuntimeError, match="Nothing discovered") as exc_info:
            routes.select_routes()

        message = str(exc_info.value)
        assert "app.packages" in message
        assert "app.agents" in message


class TestBuildBootstrapModelRules:
    def test_build_bootstrap_sqlalchemy_without_models_warns_and_starts(
        self, discovery_project: DiscoveryProject, caplog: pytest.LogCaptureFixture
    ) -> None:
        project = discovery_project(None, _MANUAL_INTERFACE)

        with caplog.at_level(logging.WARNING, logger=sqlalchemy_backend_module.__name__):
            app = project.compose(FastAPIRuntime())

        assert app.discovered.models == ()
        assert app.kernel is not None
        assert uow_factory(app) is not None
        empty = next(r for r in caplog.records if r.msg == SqlalchemyEvent.NO_MODELS_DISCOVERED)
        assert empty.__dict__[StoresKey.STORE] == "default"

    @pytest.mark.parametrize(
        "store",
        [
            pytest.param(None, id="sqlalchemy"),
            pytest.param({"backend": "none"}, id="none"),
            pytest.param(_DYNAMODB_STORE, id="dynamodb"),
        ],
    )
    def test_build_bootstrap_rejects_autocrud_without_model_on_any_backend(
        self, store: dict[str, object] | None, discovery_project: DiscoveryProject
    ) -> None:
        project = discovery_project(store, _ORPHAN_INTERFACE)

        with pytest.raises(RuntimeError, match="OrphanOnAnyBackend") as exc_info:
            project.compose(FastAPIRuntime())

        assert "PersistenceNoneRecord" in str(exc_info.value)
        assert "app.packages" in str(exc_info.value)

    def test_build_bootstrap_accepts_auto_true_with_hand_declared_routes(
        self, discovery_project: DiscoveryProject
    ) -> None:
        app = discovery_project(None, _MANUAL_INTERFACE).compose(FastAPIRuntime())

        assert app.kernel is not None
        assert app.discovered.models == ()
