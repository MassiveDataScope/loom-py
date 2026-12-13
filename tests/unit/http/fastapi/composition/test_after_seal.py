"""Authentication and SQL validation through the composition boundary."""

from collections.abc import Callable
from functools import partial
from typing import Any

import pytest
from typer.testing import CliRunner

from loom.cli.app import app
from loom.composition import CompositionErrorCode, CompositionStateError, Runtime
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
from tests.unit.http.doubles import CountingResolver, HookRuntime, JwtSection, ProjectLoader

RuntimeFactory = Callable[[], Runtime[object]]

_CUSTOM = {"custom": True}
_TRIGGER = {"source": "http", "interfaces": ["ConfigPingInterface"]}
_LAMBDA = {"lambda": {"functions": {"api": {"trigger": _TRIGGER}}}}
_NAMED_LAMBDA: RuntimeFactory = partial(LambdaRuntime, function="api")
_CONFLICT = {
    "custom": True,
    "jwt": {
        "secret": "selector conflict: a 32-byte HS256 secret!",
        "algorithms": ["HS256"],
        "audience": "api",
    },
}
_UNRESOLVED_CONFLICT = {
    "custom": True,
    "jwt": {"secret": "${secrets:x}", "issuer": "idp", "audience": "api"},
}
_SQL_ENDPOINT = {
    "url": "http://localhost:8123",
    "backend": "clickhouse",
    "default_role": "reader",
    "sql_endpoint": {"enabled": True, "auth": "identity"},
}
_UNBOUND_ROLES = {
    "connections": {"analytics": {**_SQL_ENDPOINT, "allowed_roles": ["reader", "writer"]}}
}


class TestAfterSeal:
    def test_planned_authentication_is_unavailable(self, load_project: ProjectLoader) -> None:
        _, declaration = RestDeclaration.compose(load_project())

        with pytest.raises(CompositionStateError) as raised:
            _ = declaration.auth

        assert raised.value.issue.code == CompositionErrorCode.RESOLVED_AFTER_SEAL

    def test_callback_runs_once_with_the_sealed_container(
        self, load_project: ProjectLoader
    ) -> None:
        seen: list[LoomContainer] = []

        def observe(container: LoomContainer) -> None:
            with pytest.raises(ContainerSealed):
                container.register_instance(str, "late")
            seen.append(container)

        application = load_project().compose(HookRuntime(observe))

        assert seen == [application.kernel.container]

    def test_callback_failure_propagates_as_itself(self, load_project: ProjectLoader) -> None:
        failure = RuntimeError("after seal")

        def refuse(container: LoomContainer) -> None:
            raise failure

        with pytest.raises(RuntimeError, match="after seal") as raised:
            load_project().compose(HookRuntime(refuse))

        assert raised.value is failure


class TestRestAuthComposition:
    def test_identity_bound_sql_endpoint_refuses_compose_after_the_store_build(
        self, load_project: ProjectLoader, store_builds: list[str]
    ) -> None:
        project = load_project(rest={"auth": {}}, sql={"connections": {"analytics": _SQL_ENDPOINT}})

        with pytest.raises(ConfigError, match="the application configures no authentication"):
            project.compose(FastAPIRuntime())

        assert store_builds == ["build"]

    def test_unbound_sql_roles_refuse_compose_after_the_store_build(
        self, load_project: ProjectLoader, jwt_section: JwtSection, store_builds: list[str]
    ) -> None:
        project = load_project(rest={"auth": {"jwt": jwt_section()}}, sql=_UNBOUND_ROLES)

        with pytest.raises(ConfigError, match="no role is bound"):
            project.compose(FastAPIRuntime())

        assert store_builds == ["build"]

    def test_named_lambda_refuses_missing_authenticator_after_the_store_build(
        self, load_project: ProjectLoader, store_builds: list[str]
    ) -> None:
        project = load_project(rest={"auth": _CUSTOM}, sections=_LAMBDA)

        with pytest.raises(ConfigError, match="received no 'authenticator'"):
            project.compose(_NAMED_LAMBDA())

        assert store_builds == ["build"]

    @pytest.mark.parametrize(
        ("runtime", "rest", "sections", "path"),
        [
            (FastAPIRuntime, {"auth": _CONFLICT}, {}, r"app\.rest"),
            (
                _NAMED_LAMBDA,
                {},
                {"lambda": {"functions": {"api": {"trigger": {**_TRIGGER, "auth": _CONFLICT}}}}},
                r"lambda\.functions\.api\.trigger\.auth",
            ),
        ],
        ids=["app", "trigger"],
    )
    def test_selector_conflict_is_a_decode_error_before_store_builds(
        self,
        load_project: ProjectLoader,
        store_builds: list[str],
        runtime: RuntimeFactory,
        rest: dict[str, Any],
        sections: dict[str, Any],
        path: str,
    ) -> None:
        project = load_project(rest=rest, sections=sections)

        with pytest.raises(
            ConfigError, match=f"Config section '{path}.*Exactly one authentication mechanism"
        ):
            project.compose(runtime())

        assert store_builds == []

    @pytest.mark.usefixtures("absent_boto3")
    @pytest.mark.parametrize(
        ("rest_auth", "functions", "path"),
        [
            (_UNRESOLVED_CONFLICT, {}, "app.rest.auth"),
            (
                _CUSTOM,
                {"api": {"trigger": {**_TRIGGER, "auth": _UNRESOLVED_CONFLICT}}},
                "lambda.functions.api.trigger.auth",
            ),
            (
                _CUSTOM,
                {"api.v1": {"trigger": {**_TRIGGER, "auth": _UNRESOLVED_CONFLICT}}},
                "lambda.functions.api.v1.trigger.auth",
            ),
        ],
        ids=["app", "trigger", "dotted-function"],
    )
    def test_deploy_check_reports_the_raw_conflict_without_resolving_the_secret(
        self,
        fixture_project: ProjectFactory,
        rest_auth: dict[str, Any],
        functions: dict[str, Any],
        path: str,
    ) -> None:
        config = fixture_project(
            rest={**NO_DOCS, "auth": rest_auth},
            sections={"stores": {}, "lambda": {"functions": functions}},
        )

        finding = CliRunner().invoke(app, ["check", "--deploy", "--env", "test", config])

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
        load_project: ProjectLoader,
        store_builds: list[str],
        sql: dict[str, object],
        message: str,
    ) -> None:
        project = load_project(rest={"auth": _CUSTOM}, sql=sql)

        with pytest.raises(ConfigError, match=message):
            project.compose(FastAPIRuntime())

        assert store_builds == []

    @pytest.mark.parametrize(
        ("runtime", "sections"),
        [(FastAPIRuntime, {}), (_NAMED_LAMBDA, _LAMBDA)],
        ids=["fastapi", "named-lambda"],
    )
    def test_the_sql_section_is_decoded_once_per_composition(
        self,
        load_project: ProjectLoader,
        sql_reads: CountingResolver,
        runtime: RuntimeFactory,
        sections: dict[str, Any],
    ) -> None:
        connection = {**_SQL_ENDPOINT, "sql_endpoint": {}, "default_role": "${count:reader}"}
        project = load_project(sql={"connections": {"analytics": connection}}, sections=sections)

        project.compose(runtime())

        assert sql_reads.reads == 1

    def test_missing_installer_section_wins_over_missing_authenticator(
        self, load_project: ProjectLoader, installer_package: str
    ) -> None:
        project = load_project(rest={"auth": _CUSTOM})
        project.app.packages.append(installer_package)

        with pytest.raises(ConfigError, match="RequiredInstaller.*required_settings"):
            project.compose(FastAPIRuntime())

    @pytest.mark.parametrize(
        ("runtime_factory", "sections"),
        [(FastAPIRuntime, {}), (_NAMED_LAMBDA, _LAMBDA)],
        ids=["fastapi", "lambda"],
    )
    def test_failed_auth_resolution_consumes_the_runtime(
        self,
        load_project: ProjectLoader,
        runtime_factory: RuntimeFactory,
        sections: dict[str, Any],
    ) -> None:
        runtime = runtime_factory()
        project = load_project(rest={"auth": _CUSTOM}, sections=sections)
        with pytest.raises(ConfigError, match="received no 'authenticator'"):
            project.compose(runtime)

        with pytest.raises(CompositionStateError) as raised:
            runtime.recipe(project)

        assert raised.value.issue.code == CompositionErrorCode.RUNTIME_ALREADY_COMPOSED

    @pytest.mark.parametrize(
        "sql", [None, _UNBOUND_ROLES], ids=["challenge-only", "before-unbound-sql-roles"]
    )
    def test_invalid_challenge_fails_without_mount(
        self, load_project: ProjectLoader, sql: dict[str, Any] | None
    ) -> None:
        runtime = FastAPIRuntime(authenticator=UncheckedChallengeAuthenticator(""))

        with pytest.raises(ConfigError, match="www_authenticate"):
            load_project(rest={"auth": _CUSTOM}, sql=sql).compose(runtime)

    def test_mount_uses_the_challenge_captured_at_compose(
        self, load_project: ProjectLoader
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
