"""Authentication selected from an installer at the public composition boundary."""

import inspect
import json
import re
from collections.abc import Callable
from typing import Any, cast

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner, Result

from loom.cli.app import app
from loom.composition import Project
from loom.core.config.convert import dump_config
from loom.core.config.errors import ConfigError
from loom.core.di.container import LoomContainer
from loom.core.resources import Resource
from loom.http.auth.abc import Authenticator
from loom.http.auth.config import RestAuthConfig
from loom.http.fastapi._auth.wiring import ResolvedAuth
from loom.http.fastapi.app import create_app
from loom.http.fastapi.runtime import FastAPIRuntime, RestDeclaration
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.testing import make
from tests.helpers.auth_installer import CUSTOM_AUTH, CUSTOM_SERVICES, AuthInstaller
from tests.helpers.authenticators import HeaderAuthenticator, LegacyAuthenticator
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.unit.http.fastapi.composition.conftest import AUTH_SENTINEL, AuthSettings

_HEADER = {"x-subject": "alice"}


class NonCallableAuthenticator(HeaderAuthenticator):
    authenticate = cast(Any, 42)


class SynchronousAuthenticator(HeaderAuthenticator):
    authenticate = cast(Any, lambda self, credentials: None)


class NamelessAuthenticator(HeaderAuthenticator):
    def __init__(self) -> None:
        super().__init__()
        del self.name


class TestInstallerAuthentication:
    def test_named_custom_lambda_requires_a_binding_at_compose(
        self, fixture_project: ProjectFactory
    ) -> None:
        project = Project.load(fixture_project(sections={"services": CUSTOM_SERVICES}))

        with pytest.raises(ConfigError, match=r"no installer binds Authenticator.*app\.packages"):
            project.compose(LambdaRuntime(service="api"))

    def test_two_prepared_projects_keep_their_own_binding(
        self, fixture_project: ProjectFactory, auth_installer: AuthInstaller
    ) -> None:
        first, second = HeaderAuthenticator(), HeaderAuthenticator()
        rest = {"auth": CUSTOM_AUTH}
        first_path = fixture_project("first", rest=rest, packages=(auth_installer.package(first),))
        second_path = fixture_project(
            "second", rest=rest, packages=(auth_installer.package(second),)
        )

        with TestClient(create_app(first_path)) as client:
            first_reply = client.get("/ping/", headers=_HEADER)
        with TestClient(create_app(second_path)) as client:
            second_reply = client.get("/ping/", headers={"x-subject": "bob"})

        assert (
            first_reply.status_code,
            second_reply.status_code,
            [c.header("x-subject") for c in first.seen],
            [c.header("x-subject") for c in second.seen],
        ) == (200, 200, ["alice"], ["bob"])

    def test_an_unused_binding_does_not_authenticate(
        self, fixture_project: ProjectFactory, auth_installer: AuthInstaller
    ) -> None:
        binding = HeaderAuthenticator()
        path = fixture_project(rest=NO_DOCS, packages=(auth_installer.package(binding),))

        with TestClient(create_app(path)) as client:
            response = client.get("/ping/", headers=_HEADER)

        assert (response.status_code, binding.seen) == (200, [])

    @pytest.mark.parametrize(
        "binding",
        [
            pytest.param(NonCallableAuthenticator(), id="non-callable"),
            pytest.param(SynchronousAuthenticator(), id="synchronous"),
            pytest.param(LegacyAuthenticator(), id="missing-challenge"),
            pytest.param(NamelessAuthenticator(), id="missing-name"),
        ],
    )
    def test_compose_requires_the_authenticator_contract(self, binding: object) -> None:
        container = LoomContainer()
        container.register_instance(Authenticator, binding)
        container.seal()
        name = re.escape(type(binding).__qualname__)

        with pytest.raises(ConfigError, match=rf"{name}.*async def authenticate"):
            ResolvedAuth.from_config(make(RestAuthConfig, custom=True), container)

    def test_direct_construction_requires_the_challenge_attribute(self) -> None:
        with pytest.raises(AttributeError, match="www_authenticate"):
            ResolvedAuth(authenticator=cast(Authenticator, LegacyAuthenticator()), jwt_config=None)

    def test_fastapi_compose_refuses_an_invalid_installer_binding(
        self, fixture_project: ProjectFactory, auth_installer: AuthInstaller
    ) -> None:
        binding = SynchronousAuthenticator()
        path = fixture_project(
            rest={"auth": CUSTOM_AUTH}, packages=(auth_installer.package(binding),)
        )

        project = Project.load(path)
        runtime = FastAPIRuntime()

        with pytest.raises(
            ConfigError, match=rf"{type(binding).__qualname__}.*async def authenticate"
        ):
            project.compose(runtime)

    @pytest.mark.parametrize(
        "auth_entry",
        [
            pytest.param(create_app, id="create-app"),
            pytest.param(FastAPIRuntime, id="fastapi"),
            pytest.param(RestDeclaration.compose, id="rest-declaration"),
            pytest.param(LambdaRuntime, id="lambda"),
            pytest.param(LambdaHTTPHandler.compose, id="lambda-handler"),
        ],
    )
    def test_the_composition_entry_points_refuse_the_authenticator_keyword(
        self, auth_entry: Callable[..., object]
    ) -> None:
        assert "authenticator" not in inspect.signature(auth_entry).parameters

    @pytest.mark.parametrize(
        "runtime", [FastAPIRuntime, LambdaRuntime], ids=["fastapi-custom", "lambda-custom"]
    )
    async def test_resource_check_stops_startup(
        self,
        fixture_project: ProjectFactory,
        auth_installer: AuthInstaller,
        refusing_resource: Callable[[str, str], Resource],
        runtime: type[FastAPIRuntime] | type[LambdaRuntime],
    ) -> None:
        refusal = "the installed credential is invalid"
        resource = refusing_resource("api-key", refusal)
        path = fixture_project(
            rest={"auth": CUSTOM_AUTH},
            packages=(auth_installer.package(HeaderAuthenticator(), resource),),
        )
        application = Project.load(path).compose(runtime())

        running = application.running()

        with pytest.raises(ConfigError, match=refusal):
            async with running:
                pytest.fail("the application started with an invalid credential")


class TestInstallerAuthDeployment:
    def test_e001_reports_no_selector_even_with_a_binding(
        self, fixture_project: ProjectFactory, auth_installer: AuthInstaller
    ) -> None:
        path = fixture_project(
            rest=NO_DOCS, packages=(auth_installer.package(HeaderAuthenticator()),)
        )

        result = CliRunner().invoke(app, ["check", "--deploy", path])

        assert (
            "loom.rest.E001" in result.output,
            "bind an Authenticator in an installer" in result.output,
        ) == (True, True)

    def test_check_refuses_an_invalid_installer_section_without_resolving_its_secret(
        self, fixture_project: ProjectFactory, configured_auth: tuple[str, list[str]]
    ) -> None:
        package, stages = configured_auth
        stages.clear()
        path = fixture_project(
            rest={**NO_DOCS, "auth": CUSTOM_AUTH},
            sections={
                "acme": {"api_key": {"api_key": "${secrets:missing}", "unknown": True}},
                "checks": {"silenced": ["loom.cursors.E001"]},
            },
            packages=(package,),
        )

        result = CliRunner().invoke(app, ["check", "--deploy", path])

        _, marker, detail = result.output.strip().partition("reads the 'acme.api_key' ")
        assert (result.exit_code, bool(marker), detail, stages) == (
            1,
            True,
            "section: acme.api_key: unknown keys ['unknown'], missing required keys []",
            ["shape"],
        ), result.output

    def test_secret_values_stay_in_the_installer_settings(
        self,
        deployable_auth: str,
        auth_manifest: tuple[Result, str],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        project = Project.load(deployable_auth)
        application = project.compose(LambdaRuntime(service="api"))
        settings = project.config.section("acme.api_key", AuthSettings)
        verify = CliRunner().invoke(app, ["deploy", "verify", deployable_auth])

        manifest, manifest_logs = auth_manifest
        outputs = (
            repr(settings),
            repr(application),
            repr(dump_config(settings)),
            caplog.text,
            verify.output,
            manifest.output,
            manifest_logs,
        )
        assert (
            verify.exit_code,
            manifest.exit_code,
            any(AUTH_SENTINEL in item for item in outputs),
        ) == (0, 0, False), (verify.output, manifest.output)

    def test_manifest_keeps_the_custom_auth_selector_and_version(
        self, auth_manifest: tuple[Result, str]
    ) -> None:
        manifest, _ = auth_manifest
        assert manifest.exit_code == 0, manifest.stderr
        document = json.loads(manifest.stdout)

        assert (document["manifest_version"], document["services"]["api"]["event"]["auth"]) == (
            4,
            CUSTOM_AUTH,
        )
