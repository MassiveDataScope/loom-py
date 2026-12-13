"""Authentication and SQL validation through the composition boundary."""

from collections.abc import Callable
from dataclasses import replace

import pytest
from typer.testing import CliRunner

from loom.cli.app import app
from loom.composition import CompositionErrorCode, CompositionStateError, Project, Recipe
from loom.core.config import ConfigError
from loom.core.di import ContainerSealed
from loom.core.di.container import LoomContainer
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.runtime import FastAPIRuntime, RestDeclaration
from loom.serverless.aws.lambda_ import LambdaRuntime
from tests.helpers.authenticators import (
    ChangingChallengeAuthenticator,
    UncheckedChallengeAuthenticator,
)
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.unit.http.doubles import JwtSection

_CUSTOM = {"custom": True}
_TRIGGER = {"source": "http", "interfaces": ["ConfigPingInterface"]}
_LAMBDA = {"lambda": {"functions": {"api": {"trigger": _TRIGGER}}}}


class HookRuntime(FastAPIRuntime):
    def __init__(self, callback: Callable[[LoomContainer], None]) -> None:
        super().__init__()
        self.callback = callback

    def recipe(self, project: Project) -> Recipe:
        return replace(super().recipe(project), after_seal=self.callback)


class TestAfterSeal:
    def test_planned_authentication_is_unavailable(
        self, load_project: Callable[..., Project]
    ) -> None:
        _, declaration = RestDeclaration.compose(load_project())

        with pytest.raises(CompositionStateError):
            _ = declaration.auth

    def test_callback_runs_once_with_the_sealed_container(
        self, load_project: Callable[..., Project]
    ) -> None:
        seen: list[LoomContainer] = []

        def observe(container: LoomContainer) -> None:
            with pytest.raises(ContainerSealed):
                container.register_instance(str, "late")
            seen.append(container)

        application = load_project().compose(HookRuntime(observe))

        assert seen == [application.kernel.container]

    def test_callback_failure_propagates_as_itself(
        self, load_project: Callable[..., Project]
    ) -> None:
        failure = RuntimeError("after seal")

        def refuse(container: LoomContainer) -> None:
            raise failure

        with pytest.raises(RuntimeError, match="after seal") as raised:
            load_project().compose(HookRuntime(refuse))

        assert raised.value is failure


class TestRestAuthComposition:
    @pytest.mark.parametrize("role_gate", [False, True], ids=["identity", "roles"])
    def test_sql_gates_refuse_compose_after_the_store_build(
        self,
        load_project: Callable[..., Project],
        jwt_section: JwtSection,
        store_builds: list[str],
        role_gate: bool,
    ) -> None:
        connection = {
            "url": "http://localhost:8123",
            "backend": "clickhouse",
            "default_role": "reader",
            "sql_endpoint": {"enabled": True, "auth": "identity"},
        }
        if role_gate:
            connection["allowed_roles"] = ["reader", "writer"]
        project = load_project(
            rest={"auth": {"jwt": jwt_section()} if role_gate else {}},
            sql={"connections": {"analytics": connection}},
        )
        message = (
            "no role is bound" if role_gate else "the application configures no authentication"
        )

        with pytest.raises(ConfigError, match=message):
            project.compose(FastAPIRuntime())

        assert store_builds == ["build"]

    def test_named_lambda_refuses_missing_authenticator_after_the_store_build(
        self, load_project: Callable[..., Project], store_builds: list[str]
    ) -> None:
        project = load_project(rest={"auth": _CUSTOM}, sections=_LAMBDA)

        with pytest.raises(ConfigError, match="received no 'authenticator'"):
            project.compose(LambdaRuntime(function="api"))

        assert store_builds == ["build"]

    @pytest.mark.parametrize("trigger", [False, True], ids=["app", "trigger"])
    def test_selector_conflict_is_a_decode_error_before_store_builds(
        self,
        load_project: Callable[..., Project],
        store_builds: list[str],
        jwt_section: JwtSection,
        trigger: bool,
    ) -> None:
        auth = {"jwt": jwt_section(), **_CUSTOM}
        runtime = LambdaRuntime(function="api") if trigger else FastAPIRuntime()
        sections = {"lambda": {"functions": {"api": {"trigger": {**_TRIGGER, "auth": auth}}}}}
        project = load_project(rest={} if trigger else {"auth": auth}, sections=sections)
        path = r"lambda\.functions\.api\.trigger\.auth" if trigger else r"app\.rest"

        with pytest.raises(
            ConfigError,
            match=r"Config section '" + path + r".*Exactly one authentication mechanism",
        ):
            project.compose(runtime)

        assert store_builds == []

    @pytest.mark.usefixtures("absent_boto3")
    @pytest.mark.parametrize("trigger", [False, True], ids=["app", "trigger"])
    def test_deploy_check_reports_the_raw_conflict_without_resolving_the_secret(
        self, fixture_project: ProjectFactory, trigger: bool
    ) -> None:
        jwt = {"secret": "${secrets:x}", "issuer": "idp", "audience": "api"}
        auth = {"jwt": jwt, **_CUSTOM}
        sections = {"lambda": {"functions": {"api": {"trigger": {**_TRIGGER, "auth": auth}}}}}
        config = fixture_project(
            rest={**NO_DOCS, "auth": _CUSTOM if trigger else auth},
            sections={"stores": {}, **(sections if trigger else {})},
        )
        finding = CliRunner().invoke(app, ["check", "--deploy", "--env", "test", config])
        path = "lambda.functions.api.trigger.auth" if trigger else "app.rest.auth"

        assert (
            finding.exit_code,
            any("loom.rest.E004" in line and path in line for line in finding.output.splitlines()),
        ) == (1, True), (finding.output, finding.exception)

    @pytest.mark.parametrize(
        ("sql", "message"),
        [
            ({"connections": []}, "connections"),
            ({"connections": {"analytics": {"pool_size": 2}}}, "pool_size was removed"),
        ],
        ids=["invalid-shape", "retired-key"],
    )
    def test_sql_shape_is_refused_before_store_builds(
        self,
        load_project: Callable[..., Project],
        store_builds: list[str],
        sql: dict[str, object],
        message: str,
    ) -> None:
        project = load_project(rest={"auth": _CUSTOM}, sql=sql)

        with pytest.raises(ConfigError, match=message):
            project.compose(FastAPIRuntime())

        assert store_builds == []

    def test_missing_installer_section_wins_over_missing_authenticator(
        self, load_project: Callable[..., Project], installer_package: str
    ) -> None:
        project = load_project(rest={"auth": _CUSTOM})
        project.app.packages.append(installer_package)

        with pytest.raises(ConfigError, match="RequiredInstaller.*required_settings"):
            project.compose(FastAPIRuntime())

    @pytest.mark.parametrize("lambda_", [False, True], ids=["fastapi", "lambda"])
    def test_failed_auth_resolution_consumes_the_runtime(
        self, load_project: Callable[..., Project], lambda_: bool
    ) -> None:
        runtime = LambdaRuntime(function="api") if lambda_ else FastAPIRuntime()
        project = load_project(rest={"auth": _CUSTOM}, sections=_LAMBDA if lambda_ else {})
        with pytest.raises(ConfigError, match="received no 'authenticator'"):
            project.compose(runtime)

        with pytest.raises(CompositionStateError) as raised:
            runtime.recipe(project)

        assert raised.value.issue.code == CompositionErrorCode.RUNTIME_ALREADY_COMPOSED

    def test_invalid_challenge_fails_without_mount(
        self, load_project: Callable[..., Project]
    ) -> None:
        runtime = FastAPIRuntime(authenticator=UncheckedChallengeAuthenticator(""))

        with pytest.raises(ConfigError, match="www_authenticate"):
            load_project(rest={"auth": _CUSTOM}).compose(runtime)

    def test_mount_uses_the_challenge_captured_at_compose(
        self, load_project: Callable[..., Project]
    ) -> None:
        authenticator = ChangingChallengeAuthenticator()
        runtime = FastAPIRuntime(authenticator=authenticator)
        application = load_project(rest={**NO_DOCS, "auth": _CUSTOM}).compose(runtime)
        reads_at_compose = authenticator.reads
        middleware = runtime.mount(application).user_middleware

        assert (
            reads_at_compose,
            next(
                m.kwargs["www_authenticate"]
                for m in middleware
                if m.cls is AuthenticationMiddleware
            ),
        ) == (1, 'ApiKey header="X-Subject"')
