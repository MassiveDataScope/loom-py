"""Projects and probes for the REST composition boundary."""

from collections.abc import Callable
from typing import Any

import pytest

from loom.composition import Project
from loom.core.di.container import LoomContainer
from loom.core.di.installer import ConfiguredInstaller
from loom.core.model import LoomFrozenStruct
from loom.core.stores.catalog import PLUGIN_ENTRY_POINT_GROUP
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from tests.helpers.composition import ProjectFactory
from tests.helpers.installed import LoadedEntryPoint, environment_entry_points
from tests.helpers.package_writer import ScanPackage


@pytest.fixture
def store_builds() -> list[str]:
    return []


@pytest.fixture
def load_project(
    fixture_project: ProjectFactory, store_builds: list[str]
) -> Callable[..., Project]:
    class CountingStore(SQLAlchemyStorePlugin):
        def build(self, *args: Any, **kwargs: Any) -> Any:
            store_builds.append("build")
            return super().build(*args, **kwargs)

    installed = environment_entry_points().with_entries(
        LoadedEntryPoint("sqlalchemy", PLUGIN_ENTRY_POINT_GROUP, CountingStore)
    )

    def load(**options: Any) -> Project:
        return Project.load(fixture_project(**options), environment="test", installed=installed)

    return load


@pytest.fixture
def installer_package(scanned_package: ScanPackage) -> str:
    class Settings(LoomFrozenStruct):
        pass

    class RequiredInstaller(ConfiguredInstaller[Settings]):
        section = "required_settings"
        settings_type = Settings

        def install(self, container: LoomContainer) -> None:
            pass

    return scanned_package(RequiredInstaller)
