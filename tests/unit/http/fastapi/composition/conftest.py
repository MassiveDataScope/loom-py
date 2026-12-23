"""Projects and probes for the REST composition boundary."""

import logging
from typing import Any, Self

import pytest
from typer.testing import CliRunner, Result

from loom.cli.app import app
from loom.composition import Project
from loom.core.config import ConfigContext
from loom.core.di.container import LoomContainer
from loom.core.di.installer import ConfiguredInstaller
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret
from loom.core.stores.catalog import PLUGIN_ENTRY_POINT_GROUP
from loom.http.auth.abc import Authenticator
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from loom.testing.jwt_auth import jwt_test_auth
from tests.helpers.auth_installer import CUSTOM_SERVICES
from tests.helpers.authenticators import HeaderAuthenticator
from tests.helpers.composition import NO_DOCS, ProjectFactory, write_project
from tests.helpers.installed import LoadedEntryPoint, environment_entry_points
from tests.helpers.loggers import CapturingHandler, root_logger_kept
from tests.helpers.package_writer import ScanPackage
from tests.unit.http.doubles import CountingResolver, ProjectLoader


@pytest.fixture
def store_builds() -> list[str]:
    return []


@pytest.fixture
def sql_reads() -> CountingResolver:
    return CountingResolver()


@pytest.fixture
def load_project(
    fixture_project: ProjectFactory, store_builds: list[str], sql_reads: CountingResolver
) -> ProjectLoader:
    class CountingStore(SQLAlchemyStorePlugin):
        def build(self, *args: Any, **kwargs: Any) -> Any:
            store_builds.append("build")
            return super().build(*args, **kwargs)

    installed = environment_entry_points().with_entries(
        LoadedEntryPoint("sqlalchemy", PLUGIN_ENTRY_POINT_GROUP, CountingStore)
    )

    def load(**options: Any) -> Project:
        config = fixture_project(**options)
        return Project.load(config, environment="test", installed=installed, resolvers=[sql_reads])

    return load


@pytest.fixture
def installer_package(scanned_package: ScanPackage) -> str:
    class Settings(LoomFrozenStruct):
        name: str

    class RequiredInstaller(ConfiguredInstaller[Settings]):
        section = "required_settings"
        settings_type = Settings

        def install(self, container: LoomContainer) -> None:
            pass

    return scanned_package(RequiredInstaller)


AUTH_SENTINEL = "secret-that-must-stay-in-the-installer"


class AuthSettings(LoomFrozenStruct, forbid_unknown_fields=True):
    """The installer's typed credential section."""

    api_key: Secret[str] | None = None


@pytest.fixture(scope="module")
def configured_auth(module_scanned_package: ScanPackage) -> tuple[str, list[str]]:
    stages: list[str] = []

    class StagedAuthInstaller(ConfiguredInstaller[AuthSettings]):
        section = "acme.api_key"
        settings_type = AuthSettings

        @classmethod
        def check_config(cls, config: ConfigContext) -> None:
            stages.append("shape")
            super().check_config(config)

        @classmethod
        def from_config(cls, config: ConfigContext) -> Self:
            stages.append("startup decode")
            return super().from_config(config)

        def install(self, container: LoomContainer) -> None:
            container.register_instance(Authenticator, HeaderAuthenticator())
            stages.append("install")

    return module_scanned_package(StagedAuthInstaller), stages


@pytest.fixture(scope="class")
def deployable_auth(
    tmp_path_factory: pytest.TempPathFactory, configured_auth: tuple[str, list[str]]
) -> str:
    """A named HTTP Lambda whose authentication settings carry a typed secret."""
    package, _ = configured_auth
    jwt = jwt_test_auth(audience="api", issuer="idp")
    selector = {
        "secret": jwt.secret,
        "algorithms": list(jwt.config.algorithms),
        "audience": jwt.config.audience,
        "issuer": jwt.config.issuer,
    }
    return write_project(
        tmp_path_factory.mktemp("deployable_auth"),
        rest={**NO_DOCS, "auth": {"jwt": selector}},
        sections={
            "acme": {"api_key": {"api_key": AUTH_SENTINEL}},
            "services": CUSTOM_SERVICES,
            "checks": {"silenced": ["loom.cursors.E001"]},
        },
        packages=(package,),
    )


@pytest.fixture(scope="class")
def auth_manifest(deployable_auth: str) -> tuple[Result, str]:
    handler = CapturingHandler()
    with root_logger_kept() as root:
        root.setLevel(logging.INFO)
        root.addHandler(handler)
        result = CliRunner().invoke(app, ["deploy", "manifest", deployable_auth])
    return result, "\n".join(handler.format(record) for record in handler.records)
