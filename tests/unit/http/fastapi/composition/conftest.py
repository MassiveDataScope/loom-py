"""Projects and probes for the REST composition boundary."""

from collections.abc import Callable
from contextlib import nullcontext
from functools import partial
from typing import Any

import pytest

from loom.composition import Project
from loom.core.config.errors import ConfigError
from loom.core.di.container import LoomContainer
from loom.core.di.installer import ConfiguredInstaller
from loom.core.model import LoomFrozenStruct
from loom.core.resources import Resource
from loom.core.stores.catalog import PLUGIN_ENTRY_POINT_GROUP
from loom.http.fastapi.app import create_app
from loom.http.fastapi.runtime import FastAPIRuntime, RestDeclaration
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from loom.testing import make
from tests.helpers.auth_installer import AUTH_SENTINEL, CUSTOM_LAMBDA, AuthInstaller
from tests.helpers.authenticators import HeaderAuthenticator
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.helpers.installed import LoadedEntryPoint, environment_entry_points
from tests.helpers.package_writer import ScanPackage
from tests.unit.http.doubles import CountingResolver, JwtSection, ProjectLoader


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


@pytest.fixture
def deployable_auth(
    fixture_project: ProjectFactory, auth_installer: AuthInstaller, jwt_section: JwtSection
) -> str:
    """A named HTTP Lambda whose authentication settings carry a typed secret."""
    return auth_installer.in_config(
        partial(
            fixture_project,
            rest={**NO_DOCS, "auth": {"jwt": jwt_section(audience="api", issuer="idp")}},
            sections={
                "acme": {"api_key": {"api_key": AUTH_SENTINEL}},
                "lambda": CUSTOM_LAMBDA,
                "checks": {"silenced": ["loom.cursors.E001"]},
            },
        ),
        HeaderAuthenticator(),
    )


@pytest.fixture
def auth_entry(
    request: pytest.FixtureRequest, fixture_project: ProjectFactory
) -> Callable[..., object]:
    """Bind the required arguments of the requested entry point."""
    entry = request.param
    if entry == "fastapi":
        return FastAPIRuntime
    if entry == "lambda":
        return LambdaRuntime
    path = fixture_project(rest=NO_DOCS)
    if entry == "create-app":
        return partial(create_app, path)
    project = Project.load(path)
    return {
        "rest-declaration": partial(RestDeclaration.compose, project),
        "lambda-handler": partial(LambdaHTTPHandler.compose, project, None),
    }[entry]


@pytest.fixture
def refused_credential() -> Resource:
    """Open only if the Authenticator's startup check accepts its credential."""

    async def verify() -> None:
        raise ConfigError("the installed credential is invalid")

    return make(Resource, name="api-key", manager=nullcontext, check=verify)
