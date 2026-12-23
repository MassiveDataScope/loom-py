"""One configuration, several Lambdas: ``app.entry`` and ``services``."""

from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from typing import cast

import pytest
from fastapi import FastAPI

from loom.composition import Project
from loom.core.bootstrap import BootstrapError
from loom.core.checks import DeployCheckError
from loom.core.config import ConfigError
from loom.http.auth.abc import Authenticator
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.rest._selection import InterfaceCompilationError
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.manifest import DeployManifest
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.serverless.aws.lambda_.triggers.sqs import SQSBatch
from tests.helpers.auth_installer import AuthInstaller
from tests.helpers.authenticators import HeaderAuthenticator
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.composition import AMBIGUOUS_INTERFACE, UNKNOWN_INTERFACE
from tests.helpers.lambda_jobs import jobs_trigger
from tests.helpers.lambda_services import lambda_service
from tests.unit.serverless.aws.lambda_.http._clients import lambda_client
from tests.unit.serverless.aws.lambda_.http._contract_app import bearer
from tests.unit.serverless.aws.lambda_.http.doubles import (
    ITEM_HTTP,
    ITEM_ONLY,
    OK_HEADERS,
    PUBLIC_AND_ADMIN,
    ContractProject,
    NamedProject,
    OpenNamedProject,
    Serve,
)

_UNSERVED_WARNING = "No service serves"
_UNAUTHENTICATED_ITEM = NamedProject.http("ItemInterface", auth={})
_CUSTOM_AUTH_ITEM = NamedProject.http("ItemInterface", auth={"custom": True})


class TestNamedServices:
    def test_a_dynamodb_service_refuses_what_a_sibling_interface_lists(
        self, dynamodb_sibling_project: str, serve: Serve
    ) -> None:
        with pytest.raises(
            BootstrapError,
            match=r"main_repo: Listable\[Record\] is not served by the repository of Record",
        ):
            serve(dynamodb_sibling_project)

    def test_an_http_service_serves_only_its_interfaces(
        self, project: OpenNamedProject, serve: Serve
    ) -> None:
        call = lambda_client(
            cast(LambdaHTTPHandler, serve(project("public_api", PUBLIC_AND_ADMIN).save()))
        )

        assert call("GET", "/items/12", headers=bearer("alice")).status == 200
        assert call("GET", "/ops/admin", headers=bearer("alice", "admin")).status == 404

    def test_a_yaml_interface_is_named_by_its_key(
        self, project: OpenNamedProject, serve: Serve
    ) -> None:
        named = project("public_api", {"public_api": NamedProject.http("catalog")})
        path = named.yaml_catalog().save()

        call = lambda_client(cast(LambdaHTTPHandler, serve(path)))

        assert call("GET", "/yaml/12", headers=bearer("alice")).status == 200
        assert call("GET", "/items/12", headers=bearer("alice")).status == 404

    def test_the_entry_variable_selects_the_service_in_production(
        self, project: OpenNamedProject, serve: Serve, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = project("public_api", PUBLIC_AND_ADMIN).silence_cursor_check().save()
        monkeypatch.setenv("LOOM__APP__ENTRY", "admin_api")

        call = lambda_client(cast(LambdaHTTPHandler, serve(path, environment="production")))

        assert call("GET", "/items/12", headers=bearer("alice")).status == 404
        assert call("GET", "/ops/admin", headers=bearer("alice", "admin")).status == 200

    def test_a_service_authenticating_no_caller_stops_startup_in_production(
        self, project: OpenNamedProject, serve: Serve
    ) -> None:
        services = {"public_api": _UNAUTHENTICATED_ITEM}
        path = project("public_api", services).silence_cursor_check().save()

        with pytest.raises(DeployCheckError, match="services.public_api.trigger.auth"):
            serve(path, environment="production")

    @pytest.mark.parametrize(
        ("service", "authenticator", "headers", "status"),
        [
            (ITEM_HTTP, None, {}, 401),
            (_UNAUTHENTICATED_ITEM, None, {}, 200),
            (_CUSTOM_AUTH_ITEM, HeaderAuthenticator(), OK_HEADERS, 200),
            (_CUSTOM_AUTH_ITEM, HeaderAuthenticator(), {}, 401),
        ],
        ids=[
            "application-jwt-applies",
            "service-without-authentication",
            "installer-authenticates",
            "installer-refuses",
        ],
    )
    def test_a_service_auth_replaces_the_application_auth(
        self,
        project: OpenNamedProject,
        serve: Serve,
        service: Mapping[str, object],
        authenticator: Authenticator | None,
        headers: dict[str, str],
        status: int,
        auth_installer: AuthInstaller,
    ) -> None:
        named = project("public_api", {"public_api": service})
        packages = (auth_installer.package(authenticator),) if authenticator is not None else ()
        path = named.save(packages=packages)
        adapter = LambdaRuntime(service="public_api")

        reply = lambda_client(cast(LambdaHTTPHandler, serve(path, runtime=adapter)))(
            "GET", "/items/12", headers=headers
        )

        assert reply.status == status

    def test_jwt_serves_alongside_custom_auth_without_consulting_the_binding(
        self, project: OpenNamedProject, serve: Serve, auth_installer: AuthInstaller
    ) -> None:
        binding = HeaderAuthenticator()
        services = PUBLIC_AND_ADMIN | {"public_api": _CUSTOM_AUTH_ITEM}
        path = project("public_api", services).save(packages=(auth_installer.package(binding),))
        custom = lambda_client(cast(LambdaHTTPHandler, serve(path)))
        jwt = lambda_client(
            cast(LambdaHTTPHandler, serve(path, runtime=LambdaRuntime(service="admin_api")))
        )

        custom_status = custom("GET", "/items/12", headers=OK_HEADERS).status
        jwt_status = jwt("GET", "/ops/admin", headers=bearer("alice", "admin")).status

        assert (custom_status, jwt_status, len(binding.seen)) == (200, 200, 1)

    def test_the_entry_selects_the_service_of_a_runtime_built_in_code(
        self,
        project: OpenNamedProject,
        serve: Serve,
        monkeypatch: pytest.MonkeyPatch,
        auth_installer: AuthInstaller,
    ) -> None:
        services = PUBLIC_AND_ADMIN | {"public_api": _CUSTOM_AUTH_ITEM}
        monkeypatch.setenv("LOOM__APP__ENTRY", "public_api")
        path = project("admin_api", services).save(
            packages=(auth_installer.package(HeaderAuthenticator()),)
        )
        adapter = LambdaRuntime()

        call = lambda_client(cast(LambdaHTTPHandler, serve(path, runtime=adapter)))

        assert call("GET", "/items/12", headers=OK_HEADERS).status == 200
        assert call("GET", "/ops/admin", headers=OK_HEADERS).status == 404

    def test_a_route_disabled_in_another_service_still_composes(
        self, project: OpenNamedProject, serve: Serve
    ) -> None:
        path = project("public_api", PUBLIC_AND_ADMIN).disable("GET", "/ops/explode").save()

        call = lambda_client(cast(LambdaHTTPHandler, serve(path)))

        assert call("GET", "/items/12", headers=bearer("alice")).status == 200

    def test_a_disabled_route_no_service_declares_is_refused(
        self, project: OpenNamedProject, serve: Serve
    ) -> None:
        path = project("public_api", PUBLIC_AND_ADMIN).disable("GET", "/ops/nowhere").save()

        with pytest.raises(InterfaceCompilationError, match="matches no route"):
            serve(path)

    def test_an_explicit_runtime_wins_over_the_entry(
        self, project: OpenNamedProject, serve: Serve
    ) -> None:
        path = project("no_such_function", {}).save()

        assert isinstance(serve(path, runtime=FastAPIRuntime()), FastAPI)

    @pytest.mark.parametrize(
        ("entry", "built"),
        [("fastapi", FastAPI), ("lambda", LambdaHTTPHandler)],
        ids=["fastapi-FastAPI", "lambda-LambdaHTTPHandler"],
    )
    def test_a_built_in_http_entry_selects_its_runtime(
        self,
        project: OpenNamedProject,
        serve: Serve,
        entry: str,
        built: type[FastAPI] | type[LambdaHTTPHandler],
    ) -> None:
        assert isinstance(serve(project(entry, {}).save()), built)

    def test_an_sqs_entry_serves_the_jobs(
        self, project: OpenNamedProject, serve: Serve, island: FakeAwsIsland
    ) -> None:
        worker = lambda_service(jobs_trigger())
        path = project("worker", {"worker": worker}).manifest_discovery().jobs_queue().save()

        handler = cast(SQSBatch, serve(path))

        assert handler({"Records": []}, None) == {"batchItemFailures": []}

    def test_startup_emits_no_python_warning_for_unserved_interfaces(
        self, project: OpenNamedProject, serve: Serve, recwarn: pytest.WarningsRecorder
    ) -> None:
        path = project("public_api", ITEM_ONLY).save()

        serve(path)

        assert not any(_UNSERVED_WARNING in str(warning.message) for warning in recwarn)

    def test_manifest_emits_no_python_warning_for_unserved_interfaces(
        self, project: OpenNamedProject, recwarn: pytest.WarningsRecorder
    ) -> None:
        named = project("public_api", ITEM_ONLY)
        written = Project.as_written(named.save())

        DeployManifest.from_project(written)

        assert not any(_UNSERVED_WARNING in str(warning.message) for warning in recwarn)

    @pytest.mark.parametrize(
        ("entry", "services", "message"),
        [
            (
                "public_api",
                {"public_api": NamedProject.http("MissingInterface")},
                UNKNOWN_INTERFACE,
            ),
            (
                "public_api",
                {"public_api": ITEM_HTTP, "other": NamedProject.http("MissingInterface")},
                UNKNOWN_INTERFACE,
            ),
            (
                "public_api",
                {"public_api": ITEM_HTTP, "other": deepcopy(ITEM_HTTP)},
                r"'ItemInterface' is served by both services\.(other|public_api) and",
            ),
            (
                "public_api",
                {
                    "public_api": lambda_service(
                        {
                            "source": "http",
                            "interfaces": ["ItemInterface"],
                            "queue": "orders",
                        }
                    )
                },
                "unknown field `queue`",
            ),
            (
                "public_api",
                {"public_api": {"runtime": {"kind": "lambda"}}},
                "missing required field `trigger`",
            ),
            (
                "worker",
                {"worker": lambda_service({"source": "jobs", "auth": {}})},
                "unknown field `auth`",
            ),
            ("missing", ITEM_ONLY, r"declares no service 'missing' \(declared: public_api\)"),
        ],
        ids=[
            "unknown-interface",
            "unknown-sibling-interface",
            "interface-in-two-services",
            "http-with-a-queue",
            "neither",
            "auth-on-jobs",
            "undeclared-entry",
        ],
    )
    def test_a_misdeclared_service_fails_at_startup(
        self,
        project: OpenNamedProject,
        serve: Serve,
        entry: str,
        services: Mapping[str, object],
        message: str,
    ) -> None:
        path = project(entry, services).save()
        with pytest.raises(ConfigError, match=message):
            serve(path)

    def test_an_ambiguous_interface_fails_at_startup(
        self, project: OpenNamedProject, serve: Serve
    ) -> None:
        path = project("public_api", ITEM_ONLY).second_item_interface().save()
        with pytest.raises(ConfigError, match=AMBIGUOUS_INTERFACE):
            serve(path)

    def test_an_explicit_undeclared_service_fails_at_startup(
        self, project: OpenNamedProject, serve: Serve
    ) -> None:
        path = project("lambda", ITEM_ONLY).save()
        with pytest.raises(ConfigError, match=r"declares no service 'typo'"):
            serve(path, runtime=LambdaRuntime(service="typo"))

    def test_without_an_entry_create_app_needs_a_runtime(
        self, contract_project: ContractProject, serve: Serve
    ) -> None:
        path = contract_project()

        with pytest.raises(ConfigError, match="runtime= or app.entry"):
            serve(path)

    def test_a_service_never_reads_the_secret_of_another_service(
        self, project: OpenNamedProject, serve: Serve
    ) -> None:
        named = project("public_api", PUBLIC_AND_ADMIN)
        named.auth_through_secret("admin_api", str(named.path.parent / "absent.key"))

        assert serve(named.save()) is not None

    def test_a_service_reads_its_own_secret(self, project: OpenNamedProject, serve: Serve) -> None:
        named = project("admin_api", PUBLIC_AND_ADMIN)
        named.auth_through_secret("admin_api", str(named.path.parent / "absent.key"))

        path = named.save()

        with pytest.raises(ConfigError, match="Could not read secret 'admin_api_jwt'"):
            serve(path)
