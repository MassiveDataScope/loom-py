"""Start-up and ``loom check`` reject the same structural errors with the same message."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path

import pytest
import yaml

from loom.composition import Recipe
from loom.composition.checked import CheckedProject
from loom.composition.phases import build_stores
from loom.composition.project import Project
from loom.core.config import ConfigContext, ConfigError
from loom.core.discovery.base import AppComponents
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores import SERVER_PROFILE
from loom.core.stores.catalog import StoreCatalog
from tests.helpers.store_plugins import NO_PLUGIN, WITHOUT_ITS_DRIVER

WriteConfig = Callable[[Mapping[str, object]], str]

_NO_REST: tuple[str, ...] = ("app.rest",)


def _start_up(config: str) -> object:
    return Project.load(config, environment="test").catalog


def _check(config: str) -> object:
    return CheckedProject.load(config, environment="test", excluded=_NO_REST)


@pytest.fixture
def write_config(tmp_path: Path) -> WriteConfig:
    def write(document: Mapping[str, object]) -> str:
        path = tmp_path / "app.yaml"
        path.write_text(yaml.safe_dump(document), encoding="utf-8")
        return str(path)

    return write


class TestSameRulesAtStartUpAndInLoomCheck:
    @pytest.mark.parametrize(
        ("document", "message"),
        [
            (
                {"app": {"name": "acme", "discovery": {"mode": "modules"}}},
                "app.discovery is removed",
            ),
            ({"app": {"code_path": "."}}, "app.name is required"),
            ({"celery": {}}, "app.name is required"),
            (
                {"app": {"name": "acme"}, "stores": {"main": {"backend": "typo"}}},
                "Unknown store plugin 'typo'",
            ),
        ],
        ids=["discovery", "no name", "no app section", "backend typo"],
    )
    def test_both_refuse_with_the_same_message(
        self,
        write_config: WriteConfig,
        document: Mapping[str, object],
        message: str,
    ) -> None:
        config = write_config(document)

        with pytest.raises(ConfigError, match=message) as at_start_up:
            _start_up(config)
        with pytest.raises(ConfigError, match=message) as in_check:
            _check(config)

        assert str(at_start_up.value) == str(in_check.value)

    def test_a_placeholder_application_name_counts_as_present(
        self,
        write_config: WriteConfig,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("ACME_APP_NAME", "acme")
        config = write_config({"app": {"name": "${oc.env:ACME_APP_NAME}"}})

        assert Project.load(config, environment="test").app.name == "acme"
        assert CheckedProject.load(config, environment="test", excluded=_NO_REST).config is not None

    def test_check_leaves_a_placeholder_application_name_unresolved(
        self, write_config: WriteConfig
    ) -> None:
        config = write_config({"app": {"name": "${oc.env:ACME_NAME_NEVER_SET}"}})

        assert CheckedProject.load(config, environment="test", excluded=_NO_REST).config is not None


class TestPluginsLoadedPerStore:
    @pytest.fixture
    def config(self, write_config: WriteConfig) -> str:
        return write_config(
            {
                "app": {"name": "acme"},
                "stores": {
                    "main": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite://"},
                    "documents": {"backend": "mongo", "uri": "mongodb://localhost"},
                    "warehouse": {"backend": "clickhouse", "host": "localhost"},
                },
            }
        )

    @pytest.mark.parametrize("backend", ["sqlalchemy", "mongo"])
    def test_check_loads_the_plugin_of_every_declared_store(
        self, config: str, installed: InstalledEntryPoints, backend: str
    ) -> None:
        without_it = installed.with_entries(WITHOUT_ITS_DRIVER[backend])

        with pytest.raises(ConfigError, match=f"store plugin '{backend}' needs 'acme_driver'"):
            CheckedProject.load(config, environment="test", excluded=_NO_REST, installed=without_it)

    def test_check_loads_no_plugin_for_a_connection_only_store(
        self, config: str, installed: InstalledEntryPoints
    ) -> None:
        without_it = installed.with_entries(WITHOUT_ITS_DRIVER["clickhouse"])

        checked = CheckedProject.load(
            config, environment="test", excluded=_NO_REST, installed=without_it
        )

        assert checked.config is not None

    def test_start_up_loads_only_the_backends_of_stores_serving_models(
        self, config: str, without_drivers: InstalledEntryPoints
    ) -> None:
        project = Project.load(config, environment="test", installed=without_drivers)
        recipe = Recipe(
            profile=SERVER_PROFILE,
            discovered=AppComponents(models=(), use_cases=()),
            default_store_plugin="none",
        )

        stores = build_stores(project, recipe)

        assert stores.store_plugins == {"default": "none"}

    def test_a_registered_backend_no_store_declares_is_never_loaded(
        self, write_config: WriteConfig, without_drivers: InstalledEntryPoints
    ) -> None:
        config = write_config({"app": {"name": "acme"}, "stores": {"main": {"backend": "none"}}})

        checked = CheckedProject.load(
            config, environment="test", excluded=_NO_REST, installed=without_drivers
        )

        assert checked.config is not None


class TestRequireInstalled:
    def test_an_empty_catalog_resolves_nothing(self) -> None:
        catalog = StoreCatalog.from_config(ConfigContext.from_dict({}), installed=NO_PLUGIN)

        catalog.require_installed()
