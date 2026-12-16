"""Composition without a transport, and an adapter written outside loom."""

from __future__ import annotations

import dataclasses
import math
from functools import partial
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Any, assert_type

import pytest

from loom.composition import Application, Project, Recipe, create_app
from loom.core.authz.elevation import ElevationSink
from loom.core.authz.product import ENTRY_POINT_GROUP
from loom.core.checks import DeployCheckError
from loom.core.command import Command
from loom.core.config import ConfigError
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.resources import ResourceKind
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.profile import (
    SERVER_PROFILE,
    PoolDefaults,
    RuntimeProfile,
)
from loom.core.use_case.use_case import UseCase
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.testing import make
from tests.helpers.call_counts import CallCounter
from tests.helpers.composition import ExecutorCommits, ProjectFactory
from tests.helpers.deploy_checks import BILLING, ONLY_BILLING
from tests.helpers.elevation import Product
from tests.helpers.installed import LoadedEntryPoint
from tests.helpers.store_plugins import NO_PLUGIN, FakePlugin
from tests.unit.composition.conftest import RecordingStores


class AcmeTransportFreeAdapter:
    """No transport at all: what a script or a test composes."""

    def recipe(self, project: Project) -> Recipe:
        return Recipe(
            profile=SERVER_PROFILE,
            discovered=project.discovered,
            default_store_plugin="sqlalchemy",
        )

    def mount(self, application: Application) -> Application:
        return application


def _bootstrap_worker(*paths: str, config_dir: str) -> object:
    celery_bootstrap = pytest.importorskip("loom.celery.bootstrap")
    return celery_bootstrap.bootstrap_worker(*paths, config_dir=config_dir)


class _CreateRecord(Command, frozen=True):
    name: str


_TINY = RuntimeProfile(
    name="tiny",
    pool=PoolDefaults(size=1, max_overflow=0, timeout_s=5, recycle_s=300, pre_ping=True),
)


class _Answer(UseCase[Any, int]):
    async def execute(self, **_: Any) -> int:
        return 42


class _Handler:
    def __init__(self, application: Application) -> None:
        self.application = application

    async def __call__(self) -> int:
        return int(await self.application.kernel.invoker.invoke(_Answer))


# The adapter under test: a profile of its own, one extra use case, its own result type.
class _TinyAdapter:
    def recipe(self, project: Project) -> Recipe:
        discovered = project.discovered
        return Recipe(
            profile=_TINY,
            discovered=dataclasses.replace(discovered, use_cases=(*discovered.use_cases, _Answer)),
        )

    def mount(self, application: Application) -> _Handler:
        return _Handler(application)


class TestTransportFreeComposition:
    async def test_a_runtime_of_its_own_gets_its_profile_its_use_case_and_its_type(
        self,
        fixture_project: ProjectFactory,
        recording_stores: RecordingStores,
    ) -> None:
        config = fixture_project()

        handler = create_app(
            config, runtime=_TinyAdapter(), environment="test", installed=recording_stores.installed
        )

        assert_type(handler, _Handler)
        assert [context.profile for context in recording_stores.contexts] == [_TINY]
        async with handler.application.running():
            assert await handler() == 42

    async def test_composes_and_serves_without_any_transport(
        self,
        fixture_project: ProjectFactory,
    ) -> None:
        application = Project.load(fixture_project(), environment="test").compose(
            AcmeTransportFreeAdapter()
        )
        (record,) = application.discovered.models
        (ping,) = application.discovered.use_cases

        assert not application.is_open
        assert [r.kind for r in application.resources] == [
            ResourceKind.AWS,
            ResourceKind.STORE,
            ResourceKind.TIMER,
        ]
        async with application.running():
            repository = application.kernel.container.resolve_repo(record)
            created = await repository.create(_CreateRecord(name="first"))
            found = await repository.get_by_id(created.id)
            answer = await application.kernel.invoker.invoke(ping)

        assert found is not None
        assert found.name == "first"
        assert answer == "pong"

    def test_serve_mounts_the_runtime_transport_on_the_composed_application(
        self, fixture_project: ProjectFactory
    ) -> None:
        project = Project.load(fixture_project(), environment="test")

        handler = project.serve(_TinyAdapter())

        assert_type(handler, _Handler)
        assert isinstance(handler.application, Application)
        assert not handler.application.is_open

    def test_the_runtime_under_test_stays_under_thirty_lines(self) -> None:
        source = Path(__file__).read_text(encoding="utf-8")
        start = source.index("class _TinyAdapter:")
        end = source.index("async def test_a_runtime_of_its_own")
        lines = [line for line in source[start:end].splitlines() if line.strip()]

        assert len(lines) < 30

    def test_the_composition_registers_no_elevation_sink_without_a_store_that_elevates(
        self,
        fixture_project: ProjectFactory,
    ) -> None:
        application = Project.load(fixture_project(), environment="test").compose(
            AcmeTransportFreeAdapter()
        )

        assert application.kernel.container.resolve_or_none(ElevationSink) is None

    def test_the_rollback_deadline_comes_from_the_shared_store_settings(
        self,
        fixture_project: ProjectFactory,
    ) -> None:
        project = fixture_project(settings={"rollback_timeout": 5})

        application = Project.load(project, environment="test").compose(AcmeTransportFreeAdapter())

        assert ExecutorCommits.of(application).coordinator._rollback_timeout == 5.0  # noqa: SLF001

    @pytest.mark.parametrize(
        "timeout", [0, -1, math.inf, math.nan], ids=["zero", "negative", "infinite", "nan"]
    )
    def test_a_rollback_deadline_not_a_finite_number_above_zero_is_refused(
        self, fixture_project: ProjectFactory, timeout: float
    ) -> None:
        project = fixture_project(settings={"rollback_timeout": timeout})
        adapter = AcmeTransportFreeAdapter()

        with pytest.raises(
            ConfigError, match="stores.settings.rollback_timeout must be a finite number above zero"
        ):
            Project.load(project, environment="test").compose(adapter)


class TestAuthzProduct:
    def test_no_entry_means_no_product(self, authz_project: Project) -> None:
        project = dataclasses.replace(
            authz_project, installed=make(InstalledEntryPoints, entries=())
        )

        assert project.authz_product is None

    def test_an_object_entry_returns_the_same_product(
        self, authz_project: Project, elevation_product: Product
    ) -> None:
        entry = LoadedEntryPoint("product", ENTRY_POINT_GROUP, elevation_product)
        project = dataclasses.replace(
            authz_project, installed=authz_project.installed.with_entries(entry)
        )

        assert project.authz_product is elevation_product

    def test_a_factory_entry_builds_the_product_once(
        self, authz_project: Project, elevation_product: Product
    ) -> None:
        def factory() -> Product:
            return elevation_product

        entry = LoadedEntryPoint("product", ENTRY_POINT_GROUP, factory)
        project = dataclasses.replace(
            authz_project, installed=authz_project.installed.with_entries(entry)
        )

        with CallCounter(factory.__code__) as calls:
            first, second = project.authz_product, project.authz_product

        assert first is second is elevation_product
        assert len(calls.receivers) == 1

    def test_an_entry_of_the_wrong_type_is_refused(self, authz_project: Project) -> None:
        entry = LoadedEntryPoint("product", ENTRY_POINT_GROUP, object())
        project = dataclasses.replace(
            authz_project, installed=authz_project.installed.with_entries(entry)
        )

        with pytest.raises(
            TypeError, match="an authz entry point does not provide an AuthzProduct"
        ):
            _ = project.authz_product


class TestInstalledEntryPoints:
    def test_an_added_check_set_runs_beside_the_installed_ones(
        self, fixture_project: ProjectFactory, installed: InstalledEntryPoints
    ) -> None:
        config = fixture_project(sections={"billing": {"gateway": "sandbox"}})

        with pytest.raises(DeployCheckError) as caught:
            create_app(
                config,
                runtime=AcmeTransportFreeAdapter(),
                environment="production",
                installed=installed.with_entries(BILLING),
            )

        assert [result.id for result in caught.value.results] == [
            "billing.gateway.E001",
            "loom.cursors.E001",
        ]

    def test_a_set_built_by_hand_runs_no_check_set_of_loom(
        self, fixture_project: ProjectFactory
    ) -> None:
        config = fixture_project(sections={"billing": {"gateway": "sandbox"}})

        with pytest.raises(DeployCheckError) as caught:
            create_app(
                config,
                runtime=AcmeTransportFreeAdapter(),
                environment="production",
                installed=ONLY_BILLING,
            )

        assert [result.id for result in caught.value.results] == ["billing.gateway.E001"]

    def test_the_default_read_sees_a_check_set_the_code_path_registers(
        self, billing_in_the_code_path: str
    ) -> None:
        with pytest.raises(DeployCheckError) as caught:
            create_app(
                billing_in_the_code_path,
                runtime=AcmeTransportFreeAdapter(),
                environment="production",
            )

        assert [result.id for result in caught.value.results] == [
            "billing.gateway.E001",
            "loom.cursors.E001",
        ]

    def test_start_up_and_check_both_run_a_check_set_the_code_path_registers(
        self, billing_in_the_code_path: str
    ) -> None:
        started = Project.load(billing_in_the_code_path, environment="production")
        report = Project.as_written(billing_in_the_code_path, environment="production").check()

        assert "billing" in started.installed.names("loom.deploy_checks")
        assert "billing" in report.checked

    def test_check_and_start_up_both_resolve_a_store_plugin_the_code_path_registers(
        self, ledger_in_the_code_path: str
    ) -> None:
        written = Project.as_written(ledger_in_the_code_path, environment="test")
        written.check()
        started = Project.load(ledger_in_the_code_path, environment="test")

        ledger = StoreKey("ledger")
        checked_plugin = written.catalog.resolve_plugin(ledger, default="none")
        started_plugin = started.catalog.resolve_plugin(ledger, default="none")

        assert isinstance(checked_plugin, FakePlugin)
        assert isinstance(started_plugin, FakePlugin)

    def test_the_schema_tools_load_beside_a_store_plugin_the_code_path_registers(
        self, ledger_in_the_code_path: str
    ) -> None:
        schema = StoreSchema.from_config(ledger_in_the_code_path)

        assert schema.store == DEFAULT_STORE

    def test_the_schema_tools_resolve_store_plugins_from_the_given_entry_points(
        self, fixture_project: ProjectFactory
    ) -> None:
        with pytest.raises(ConfigError, match="Unknown store plugin 'sqlalchemy'"):
            StoreSchema.from_config(fixture_project(), installed=NO_PLUGIN)

    def test_the_schema_tools_scan_the_groups_of_the_given_entry_points(
        self, fixture_project: ProjectFactory, installed: InstalledEntryPoints
    ) -> None:
        config = fixture_project(
            sections={"app": {"name": "acme", "entry_points": ["acme.models"]}}
        )
        absent = EntryPoint("absent", "acme_absent_models", "acme.models")

        with pytest.raises(
            ConfigError, match="Cannot import discovered module 'acme_absent_models'"
        ):
            StoreSchema.from_config(config, installed=installed.with_entries(absent))


class TestLoadSource:
    def test_project_load_requires_app_name_with_or_without_app_section(
        self, tmp_path: Path
    ) -> None:
        config = tmp_path / "config.yaml"
        options = {
            "config_dir": None,
            "environment": "test",
            "code_path": None,
            "resolvers": (),
            "caller": "create_app",
        }

        config.write_text("celery: {}\n", encoding="utf-8")
        with pytest.raises(ConfigError, match="app.name is required"):
            Project.load(str(config), **options)

        config.write_text("app:\n  code_path: .\n", encoding="utf-8")
        with pytest.raises(ConfigError, match="app.name is required"):
            Project.load(str(config), **options)

    def test_project_load_needs_only_the_config_paths(self, tmp_path: Path) -> None:
        config = tmp_path / "config.yaml"
        config.write_text("app:\n  name: acme\n", encoding="utf-8")

        project = Project.load(str(config))

        assert project.app.name == "acme"

    @pytest.mark.parametrize(
        ("entry", "name"),
        [
            (partial(create_app, runtime=AcmeTransportFreeAdapter()), "create_app"),
            (Project.load, "Project.load"),
            (_bootstrap_worker, "bootstrap_worker"),
        ],
        ids=["create_app", "project_load", "bootstrap_worker"],
    )
    def test_each_entry_point_names_itself_when_paths_conflict(
        self, tmp_path: Path, entry: Any, name: str
    ) -> None:
        config = tmp_path / "config.yaml"
        config.write_text("app:\n  name: acme\n", encoding="utf-8")

        with pytest.raises(ConfigError, match=rf"^{name} takes config files"):
            entry(str(config), config_dir=str(tmp_path))
