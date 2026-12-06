"""Persistence resolution in the auto-bootstrap REST app.

Backends are reached by name through the ``loom.stores.plugins`` entry
point group; these tests exercise the three loom registers, an injected one,
and the bootstrap steps around them.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest

import loom.core.plugins.entrypoints as entrypoints_module
import loom.stores.mongo.plugin as mongo_backend_module
import loom.stores.sqlalchemy.plugin as sqlalchemy_backend_module
from loom.composition import AiWiring, AppConfig
from loom.core.bootstrap.bootstrap import BootstrapError
from loom.core.config import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.discovery.base import AppComponents
from loom.core.model import BaseModel, ColumnField
from loom.core.stores import NullStorePlugin, StoreWiring
from loom.core.stores.catalog import MODELS_ONLY, StoreCapabilities, StoreSpec
from loom.core.stores.event import StoresKey
from loom.core.stores.profile import SERVER_PROFILE, StorePluginContext
from loom.core.use_case.use_case import UseCase
from loom.rest.fastapi.auto import create_app
from loom.rest.fastapi.runtime import _discover_components
from loom.rest.model import RestInterface, RestRoute
from loom.stores.dynamodb.uow import DynamoDBUnitOfWorkFactory
from loom.stores.mongo.uow import MongoUnitOfWorkFactory
from loom.stores.sqlalchemy.event import SqlalchemyEvent
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory
from tests.helpers.composition import composition_project
from tests.unit.core.repository.mongo._fake import FakeMongoClient
from tests.unit.rest._composition import SQLITE_STORE, dynamodb_store
from tests.unit.rest._composition import build_bootstrap as _build_bootstrap
from tests.unit.rest._composition import store_context as _ctx
from tests.unit.rest._fixture_app import UUID4_ID_FIELD, write_project


def _interfaces(*classes: type) -> tuple[type[RestInterface[Any]], ...]:
    """Return interface classes typed for ``AppComponents`` (``RestInterface`` is invariant)."""
    return tuple(cast(type[RestInterface[Any]], klass) for klass in classes)


_DYNAMODB_STORE = dynamodb_store("products")
_MONGO_STORE = {"backend": "mongo", "url": "mongodb://localhost:27017", "database": "demo"}


class PersistenceNoneRecord(BaseModel):
    __tablename__ = "persistence_none_records_fixture"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


def _no_models() -> AppComponents:
    return AppComponents(models=(), use_cases=())


def _agents_only() -> AppComponents:
    return AppComponents(models=(), use_cases=(), agent_specs=("agents/*.yaml",))


@pytest.fixture
def fake_mongo_client(monkeypatch: pytest.MonkeyPatch) -> FakeMongoClient:
    """Serve the Mongo backend an in-memory client so no connection is attempted."""
    client = FakeMongoClient()
    monkeypatch.setattr(
        mongo_backend_module, "build_async_mongo_client", lambda _cfg, **_extra: client
    )
    return client


@pytest.fixture
def agents_only_discovery(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "loom.composition.project.PackageScanner.discover", lambda self, agents=None: _agents_only()
    )
    monkeypatch.setattr(AiWiring, "build", classmethod(lambda cls, *args, **kwargs: cls.ABSENT))


class TestBackendSelection:
    @pytest.mark.parametrize(
        "store",
        [pytest.param(None, id="default"), pytest.param(SQLITE_STORE, id="explicit")],
    )
    def test_defaults_to_sqlalchemy(
        self, agents_only_discovery: None, store: dict[str, object] | None
    ) -> None:
        ctx = _ctx(store=store)
        _runtime, factory, _discovered, _python_interfaces = _build_bootstrap(
            AppConfig(name="demo"), ctx
        )

        assert isinstance(factory, SQLAlchemyUnitOfWorkFactory)

    def test_selects_dynamodb_backend(self, agents_only_discovery: None) -> None:
        _runtime, factory, _discovered, _python_interfaces = _build_bootstrap(
            AppConfig(name="demo"), _ctx(store=_DYNAMODB_STORE)
        )

        assert isinstance(factory, DynamoDBUnitOfWorkFactory)

    def test_selects_mongo_backend(
        self, agents_only_discovery: None, fake_mongo_client: FakeMongoClient
    ) -> None:
        _runtime, factory, _discovered, _python_interfaces = _build_bootstrap(
            AppConfig(name="demo"), _ctx(store=_MONGO_STORE)
        )

        assert isinstance(factory, MongoUnitOfWorkFactory)

    def test_none_has_no_unit_of_work(self, agents_only_discovery: None) -> None:
        _runtime, factory, _discovered, _python_interfaces = _build_bootstrap(
            AppConfig(name="demo"), _ctx(store={"backend": "none"})
        )

        assert factory is None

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

    def test_without_a_default_store_the_api_selects_sqlalchemy_and_names_the_section(
        self, tmp_path: Path
    ) -> None:
        config_path = write_project(tmp_path, store=None)

        with pytest.raises(ConfigError, match=r"'sqlalchemy' backend needs stores\.default"):
            create_app(config_path)


class TestDynamoDBBoot:
    def test_requires_its_config_section(self, tmp_path: Path) -> None:
        config_path = write_project(tmp_path, store={"backend": "dynamodb"})

        with pytest.raises(ConfigError, match="stores.default"):
            create_app(config_path)


class TestMongoBoot:
    def test_boots_without_a_database_section(
        self, tmp_path: Path, fake_mongo_client: FakeMongoClient
    ) -> None:
        config_path = write_project(tmp_path, store=_MONGO_STORE, id_field=UUID4_ID_FIELD)

        assert create_app(config_path) is not None

    def test_requires_its_config_section(self, tmp_path: Path) -> None:
        config_path = write_project(tmp_path, store={"backend": "mongo"})

        with pytest.raises(ConfigError, match="stores.default"):
            create_app(config_path)

    def test_rejects_an_autoincrement_key_naming_the_model(
        self, tmp_path: Path, fake_mongo_client: FakeMongoClient
    ) -> None:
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
    """Backend that records what the host hands it, delegating to ``none``."""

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
        wiring = NullStorePlugin().build(ctx, models, context)
        return StoreWiring(
            uow_factory=wiring.uow_factory,
            repo_registration_module=wiring.repo_registration_module,
            lifespan_init=wiring.lifespan_init,
            prepare_models=self._prepare_models,
        )

    def _prepare_models(self, models: Sequence[type[BaseModel]]) -> None:
        self.events.append(("prepare_models", tuple(models)))


class _RecordingEntryPoint:
    name = _RecordingBackend.name
    group = "loom.stores.plugins"

    def load(self) -> type[_RecordingBackend]:
        return _RecordingBackend


class _RecordingEntryPoints:
    def select(self, *, group: str) -> tuple[_RecordingEntryPoint, ...]:
        return (_RecordingEntryPoint(),) if group == _RecordingEntryPoint.group else ()


class TestInjectedStorePlugin:
    def test_injected_backend_boots_and_prepares_models_after_build(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A backend registered by another package boots through ``create_app`` unchanged."""
        monkeypatch.setattr(entrypoints_module, "entry_points", lambda: _RecordingEntryPoints())
        monkeypatch.setattr(_RecordingBackend, "events", [])
        config_path = write_project(tmp_path, store={"backend": "recording"})

        assert create_app(config_path) is not None

        steps = [step for step, _models in _RecordingBackend.events]
        assert steps == ["build", "prepare_models"]
        built, prepared = (models for _step, models in _RecordingBackend.events)
        assert built == prepared
        assert [model.__name__ for model in built] == ["ConfigRecord"]

    def test_create_app_builds_the_backend_with_the_server_profile(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(entrypoints_module, "entry_points", lambda: _RecordingEntryPoints())
        monkeypatch.setattr(_RecordingBackend, "events", [])
        monkeypatch.setattr(_RecordingBackend, "contexts", [])
        config_path = write_project(tmp_path, store={"backend": "recording"})

        create_app(config_path)

        assert [context.profile for context in _RecordingBackend.contexts] == [SERVER_PROFILE]
        assert _RecordingBackend.contexts[0].pool_metrics is None


class TestDiscoverComponents:
    def test_discover_components_accepts_agents_only_result(
        self, agents_only_discovery: None
    ) -> None:
        project = composition_project(ConfigContext.from_dict({"app": {"name": "demo"}}))
        discovered = _discover_components(project)

        assert discovered.agent_specs == ("agents/*.yaml",)

    def test_discover_components_rejects_empty_result(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "loom.composition.project.PackageScanner.discover",
            lambda self, agents=None: _no_models(),
        )
        project = composition_project(ConfigContext.from_dict({"app": {"name": "demo"}}))

        with pytest.raises(RuntimeError, match="Nothing discovered") as exc_info:
            _discover_components(project)

        message = str(exc_info.value)
        assert "app.packages" in message
        assert "app.agents" in message


class TestBuildBootstrapModelRules:
    def test_build_bootstrap_sqlalchemy_without_models_warns_and_starts(
        self,
        agents_only_discovery: None,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A project whose relational schema is still empty boots, with a warning."""
        app_cfg = AppConfig(name="demo")
        ctx = _ctx()

        with caplog.at_level(logging.WARNING, logger=sqlalchemy_backend_module.__name__):
            runtime, factory, discovered, _python_interfaces = _build_bootstrap(app_cfg, ctx)

        assert discovered.models == ()
        assert runtime is not None
        assert factory is not None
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
        self,
        store: dict[str, object] | None,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The coherence of an interface with its model does not depend on the backend."""

        class OrphanOnAnyBackend(RestInterface[PersistenceNoneRecord]):
            prefix = "/orphans"
            auto = True

        monkeypatch.setattr(
            "loom.composition.project.PackageScanner.discover",
            lambda self, agents=None: AppComponents(
                models=(), use_cases=(), classes=(OrphanOnAnyBackend,), agent_specs=()
            ),
        )
        ctx = _ctx(store=store)
        app_config = AppConfig(name="demo")

        with pytest.raises(RuntimeError, match="OrphanOnAnyBackend") as exc_info:
            _build_bootstrap(app_config, ctx)

        assert "PersistenceNoneRecord" in str(exc_info.value)
        assert "app.packages" in str(exc_info.value)

    def test_build_bootstrap_accepts_auto_true_with_hand_declared_routes(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An interface that declares its own routes generates no CRUD, so it is left alone."""

        class _ListRecords(UseCase[Any, None]):
            async def execute(self) -> None:  # pragma: no cover - never invoked
                return None

        class HandWrittenInterface(RestInterface[PersistenceNoneRecord]):
            prefix = "/hand-written"
            auto = True
            routes = (RestRoute(use_case=_ListRecords, method="GET", path=""),)

        monkeypatch.setattr(
            "loom.composition.project.PackageScanner.discover",
            lambda self, agents=None: AppComponents(
                models=(),
                use_cases=(),
                classes=(HandWrittenInterface,),
                agent_specs=(),
            ),
        )

        runtime, _wiring, discovered, _python_interfaces = _build_bootstrap(
            AppConfig(name="demo"), _ctx()
        )

        assert runtime is not None
        assert discovered.models == ()
