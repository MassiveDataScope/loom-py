"""Authentication and SQL validation through the composition boundary."""

import re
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
from tests.helpers.auth_installer import CUSTOM_AUTH, AuthInstaller
from tests.helpers.authenticators import (
    ChangingChallengeAuthenticator,
    UncheckedChallengeAuthenticator,
)
from tests.helpers.composition import NO_DOCS, ProjectFactory, scanning
from tests.helpers.lambda_services import lambda_service
from tests.unit.http.doubles import CountingResolver, HookRuntime, ProjectLoader

RuntimeFactory = Callable[[], Runtime[object]]

_TRIGGER = {"source": "http", "interfaces": ["ConfigPingInterface"]}
_LAMBDA = {"services": {"api": lambda_service(_TRIGGER, stores=["default"])}}
_NAMED_LAMBDA: RuntimeFactory = partial(LambdaRuntime, service="api")
_JWT = {
    "secret": "selector conflict: a 32-byte HS256 secret!",
    "algorithms": ["HS256"],
    "audience": "api",
}
_CONFLICT = {"custom": True, "jwt": _JWT}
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
_NOTHING_TO_SERVE = {"app": {"name": "empty", "packages": []}}
_EACH_RUNTIME = pytest.mark.parametrize(
    ("runtime", "sections"),
    [(FastAPIRuntime, {}), (_NAMED_LAMBDA, _LAMBDA)],
    ids=["fastapi", "named-lambda"],
)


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

        project = load_project()
        runtime = HookRuntime(refuse)

        with pytest.raises(RuntimeError) as raised:
            project.compose(runtime)

        assert raised.value is failure


class TestRestAuthComposition:
    @pytest.mark.parametrize(
        ("runtime", "rest", "sql", "sections", "message", "builds"),
        [
            (
                FastAPIRuntime,
                {"auth": {}},
                {"connections": {"analytics": _SQL_ENDPOINT}},
                {},
                "'app.rest.auth' selects no authentication mechanism",
                ["build"],
            ),
            (
                FastAPIRuntime,
                {"auth": {"jwt": _JWT}},
                _UNBOUND_ROLES,
                {},
                "no role is bound",
                ["build"],
            ),
            (
                FastAPIRuntime,
                {"auth": _CONFLICT},
                None,
                {},
                r"Config section 'app\.rest.*Exactly one authentication mechanism",
                [],
            ),
            (
                _NAMED_LAMBDA,
                {},
                None,
                {"services": {"api": lambda_service({**_TRIGGER, "auth": _CONFLICT})}},
                r"Config section 'services\.api\.trigger\.auth"
                r".*Exactly one authentication mechanism",
                [],
            ),
            (
                FastAPIRuntime,
                {"auth": CUSTOM_AUTH},
                {"connections": {"analytics": {"pool_size": 2}}},
                {},
                "pool_size was removed",
                [],
            ),
            (FastAPIRuntime, None, {"connections": []}, _NOTHING_TO_SERVE, "connections", []),
        ],
        ids=[
            "identity-sql-unauthenticated",
            "unbound-sql-roles",
            "conflict-app",
            "conflict-trigger",
            "sql-retired-key",
            "sql-before-discovery",
        ],
    )
    def test_compose_refuses_the_configuration_with_its_store_builds(
        self,
        load_project: ProjectLoader,
        store_builds: list[str],
        runtime: RuntimeFactory,
        rest: dict[str, Any] | None,
        sql: dict[str, Any] | None,
        sections: dict[str, Any],
        message: str,
        builds: list[str],
    ) -> None:
        project = load_project(rest=rest, sql=sql, sections=sections)
        adapter = runtime()

        with pytest.raises(ConfigError, match=message):
            project.compose(adapter)

        assert store_builds == builds

    @pytest.mark.usefixtures("absent_boto3")
    @pytest.mark.parametrize(
        ("rest_auth", "services", "path", "found"),
        [
            (_UNRESOLVED_CONFLICT, {}, "app.rest.auth", {"loom.rest.E004"}),
            (
                CUSTOM_AUTH,
                {"api": lambda_service({**_TRIGGER, "auth": _UNRESOLVED_CONFLICT})},
                "services.api.trigger.auth",
                {"loom.rest.E004"},
            ),
            (
                CUSTOM_AUTH,
                {"api.v1": lambda_service({**_TRIGGER, "auth": _UNRESOLVED_CONFLICT})},
                "services.api.v1.trigger.auth",
                {"loom.rest.E004"},
            ),
            (
                CUSTOM_AUTH,
                {
                    "api.v1": lambda_service(
                        {**_TRIGGER, "auth": {"jwt": {"secret": "${secrets:x}"}}}
                    )
                },
                "services.api.v1.trigger.auth",
                {"loom.rest.E002", "loom.rest.E003"},
            ),
        ],
        ids=["app", "trigger", "dotted-service", "dotted-service-jwt-claims"],
    )
    def test_deploy_check_judges_each_auth_section_without_resolving_the_secret(
        self,
        fixture_project: ProjectFactory,
        rest_auth: dict[str, Any],
        services: dict[str, Any],
        path: str,
        found: set[str],
    ) -> None:
        config = fixture_project(
            rest={**NO_DOCS, "auth": rest_auth},
            sections={"stores": {}, "services": services},
        )

        finding = CliRunner().invoke(app, ["check", "--deploy", "--env", "test", config])

        reported = {
            check
            for line in finding.output.splitlines()
            if path in line
            for check in re.findall(r"loom\.rest\.E\d+", line)
        }
        assert (finding.exit_code, reported) == (1, found), (finding.output, finding.exception)

    @_EACH_RUNTIME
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
        project = scanning(load_project(rest={"auth": CUSTOM_AUTH}), installer_package)

        with pytest.raises(ConfigError, match="RequiredInstaller.*required_settings"):
            project.compose(FastAPIRuntime())

    @_EACH_RUNTIME
    def test_failed_auth_resolution_after_the_store_build_consumes_the_runtime(
        self,
        load_project: ProjectLoader,
        store_builds: list[str],
        runtime: RuntimeFactory,
        sections: dict[str, Any],
    ) -> None:
        composing = runtime()
        project = load_project(rest={"auth": CUSTOM_AUTH}, sections=sections)
        with pytest.raises(ConfigError, match="no installer binds Authenticator.*app.packages"):
            project.compose(composing)

        with pytest.raises(CompositionStateError) as raised:
            composing.recipe(project)

        assert (raised.value.issue.code, store_builds) == (
            CompositionErrorCode.RUNTIME_ALREADY_COMPOSED,
            ["build"],
        )

    @pytest.mark.parametrize(
        "sql", [None, _UNBOUND_ROLES], ids=["challenge-only", "before-unbound-sql-roles"]
    )
    def test_invalid_challenge_fails_without_mount(
        self, load_project: ProjectLoader, sql: dict[str, Any] | None, auth_installer: AuthInstaller
    ) -> None:
        project = scanning(
            load_project(rest={"auth": CUSTOM_AUTH}, sql=sql),
            auth_installer.package(UncheckedChallengeAuthenticator("")),
        )

        with pytest.raises(ConfigError, match="www_authenticate"):
            project.compose(FastAPIRuntime())

    def test_mount_uses_the_challenge_captured_at_compose(
        self, load_project: ProjectLoader, auth_installer: AuthInstaller
    ) -> None:
        authenticator = ChangingChallengeAuthenticator()
        runtime = FastAPIRuntime()
        project = scanning(
            load_project(rest={**NO_DOCS, "auth": CUSTOM_AUTH}),
            auth_installer.package(authenticator),
        )
        application = project.compose(runtime)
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
