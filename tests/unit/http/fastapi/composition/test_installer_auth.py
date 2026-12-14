"""Authentication selected from an installer at the public composition boundary."""

import json
from collections.abc import Callable
from functools import partial
from typing import Any, cast

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from loom.cli.app import app
from loom.composition import Project
from loom.core.config.convert import dump_config
from loom.core.config.errors import ConfigError
from loom.core.resources import Resource
from loom.http.fastapi.app import create_app
from loom.http.fastapi.runtime import FastAPIRuntime, RestDeclaration
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from tests.helpers.auth_installer import AuthInstaller, AuthSettings
from tests.helpers.authenticators import HeaderAuthenticator
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.unit.http.doubles import JwtSection
from tests.unit.http.fastapi.composition.conftest import AUTH_SENTINEL, CUSTOM_AUTH, CUSTOM_LAMBDA

_HEADER = {"x-subject": "alice"}


class NonCallableAuthenticator:
    name = "non-callable"
    provides_roles = False
    www_authenticate = "Bearer"
    authenticate = 42


class SynchronousAuthenticator:
    name = "synchronous"
    provides_roles = False
    www_authenticate = "Bearer"

    def authenticate(self, credentials: object) -> None:
        return None


class TestInstallerAuthentication:
    def test_named_custom_lambda_requires_a_binding_at_compose(
        self, fixture_project: ProjectFactory
    ) -> None:
        project = Project.load(fixture_project(sections={"lambda": CUSTOM_LAMBDA}))

        with pytest.raises(ConfigError, match=r"no installer binds Authenticator.*app\.packages"):
            project.compose(LambdaRuntime(function="api"))

    def test_create_app_serves_the_installed_authenticator(
        self, fixture_project: ProjectFactory, auth_installer: AuthInstaller
    ) -> None:
        binding = HeaderAuthenticator()
        path = auth_installer.in_config(fixture_project(rest={"auth": CUSTOM_AUTH}), binding)
        with TestClient(create_app(path)) as client:
            response = client.get("/ping/", headers=_HEADER)
        assert (response.status_code, len(binding.seen)) == (200, 1)

    def test_an_unused_binding_does_not_authenticate_and_e001_reports_no_selector(
        self, fixture_project: ProjectFactory, auth_installer: AuthInstaller
    ) -> None:
        binding = HeaderAuthenticator()
        path = auth_installer.in_config(fixture_project(rest=NO_DOCS), binding)
        result = CliRunner().invoke(app, ["check", "--deploy", path])
        with TestClient(create_app(path)) as client:
            response = client.get("/ping/", headers=_HEADER)
        assert (
            response.status_code,
            binding.seen,
            "loom.rest.E001" in result.output,
            "bind an Authenticator in an installer" in result.output,
        ) == (200, [], True, True)

    @pytest.mark.parametrize(
        ("binding", "type_name"),
        [
            (NonCallableAuthenticator(), "NonCallableAuthenticator"),
            (SynchronousAuthenticator(), "SynchronousAuthenticator"),
        ],
        ids=["non-callable", "synchronous"],
    )
    def test_compose_requires_a_coroutine_method(
        self,
        fixture_project: ProjectFactory,
        auth_installer: AuthInstaller,
        binding: object,
        type_name: str,
    ) -> None:
        path = auth_installer.in_config(fixture_project(rest={"auth": CUSTOM_AUTH}), binding)

        with pytest.raises(ConfigError, match=rf"{type_name}.*async def authenticate"):
            Project.load(path).compose(FastAPIRuntime())

    @pytest.mark.parametrize(
        "entry",
        [
            create_app,
            FastAPIRuntime,
            RestDeclaration.compose,
            LambdaRuntime,
            LambdaHTTPHandler.compose,
        ],
        ids=["create-app", "fastapi", "rest-declaration", "lambda", "lambda-handler"],
    )
    def test_the_composition_entry_points_refuse_the_authenticator_keyword(
        self, entry: Any, fixture_project: ProjectFactory
    ) -> None:
        path = fixture_project(rest=NO_DOCS)
        project = Project.load(path)
        entries = {
            create_app: partial(create_app, path),
            FastAPIRuntime: FastAPIRuntime,
            RestDeclaration.compose: partial(RestDeclaration.compose, project),
            LambdaRuntime: LambdaRuntime,
            LambdaHTTPHandler.compose: partial(LambdaHTTPHandler.compose, project, None),
        }

        call = cast(Callable[..., object], entries[entry])
        with pytest.raises(TypeError, match="unexpected keyword argument 'authenticator'"):
            call(authenticator=None)

    @pytest.mark.parametrize(
        ("runtime", "selector"),
        [(FastAPIRuntime, "custom"), (LambdaRuntime, "custom"), (LambdaRuntime, "jwt")],
        ids=["fastapi-custom", "lambda-custom", "lambda-jwt"],
    )
    async def test_resource_check_stops_startup(
        self,
        fixture_project: ProjectFactory,
        auth_installer: AuthInstaller,
        refused_credential: Resource,
        jwt_section: JwtSection,
        runtime: type[FastAPIRuntime] | type[LambdaRuntime],
        selector: str,
    ) -> None:
        auth = {"custom": CUSTOM_AUTH, "jwt": {"jwt": jwt_section()}}[selector]
        path = auth_installer.in_config(
            fixture_project(rest={"auth": auth}), HeaderAuthenticator(), refused_credential
        )
        application = Project.load(path).compose(runtime())

        with pytest.raises(ConfigError, match="the installed credential is invalid"):
            async with application.running():
                pytest.fail("the application started with an invalid credential")


class TestInstallerAuthDeployment:
    def test_check_refuses_an_invalid_installer_section_without_resolving_its_secret(
        self, fixture_project: ProjectFactory, auth_installer: AuthInstaller
    ) -> None:
        path = auth_installer.in_config(
            fixture_project(
                rest={**NO_DOCS, "auth": CUSTOM_AUTH},
                sections={
                    "acme": {"api_key": {"api_key": "${secrets:missing}", "unknown": True}},
                    "checks": {"silenced": ["loom.cursors.E001"]},
                },
            ),
            HeaderAuthenticator(),
        )

        result = CliRunner().invoke(app, ["check", "--deploy", path])

        assert (
            result.exit_code,
            "acme.api_key" in result.output,
            "unknown" in result.output,
            auth_installer.installs,
        ) == (1, True, True, []), result.output

    def test_secret_values_stay_in_the_installer_settings(
        self, deployable_auth: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        project = Project.load(deployable_auth)
        application = project.compose(LambdaRuntime(function="api"))
        settings = project.config.section("acme.api_key", AuthSettings)
        runner = CliRunner()
        verify = runner.invoke(app, ["deploy", "verify", deployable_auth])
        manifest = runner.invoke(app, ["deploy", "manifest", deployable_auth])

        outputs = (
            repr(settings),
            repr(application),
            repr(dump_config(settings)),
            caplog.text,
            verify.stderr,
            manifest.stdout,
        )
        assert (
            verify.exit_code,
            manifest.exit_code,
            any(AUTH_SENTINEL in item for item in outputs),
        ) == (0, 0, False), (verify.stderr, manifest.stderr)

    def test_manifest_keeps_the_custom_auth_selector_and_version(
        self, deployable_auth: str
    ) -> None:
        result = CliRunner().invoke(app, ["deploy", "manifest", deployable_auth])
        assert result.exit_code == 0, result.stderr
        document = json.loads(result.stdout)

        assert (document["manifest_version"], document["functions"]["api"]["event"]["auth"]) == (
            3,
            {"custom": True},
        )
