"""``loom check`` reads the REST declarations start-up reads, and warns on public writes.

A declaration start-up refuses is one ``RestDeclarationRefused`` at
``loom check``, naming where it is written. ``loom.rest.W002`` lists every
public route that changes state: every served API's at ``loom check``, the
running process's at start-up.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from loom.composition import Project, phases
from loom.core.checks import CheckScope, DeployReport
from loom.core.environment import Environment
from loom.core.identity import Identity
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.markers import Caller
from loom.core.use_case.outcome import Created
from loom.core.use_case.use_case import UseCase
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.rest.checks import PUBLIC_WRITE_CHECK
from loom.rest.config import RestInterfaceConfigError
from loom.rest.discovery import RestRoutes
from loom.rest.model import RestInterface, RestRoute
from loom.rest.selection import RestDeclarationRefused
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.testing import make
from tests.helpers.composition import NO_DOCS
from tests.unit.rest.doubles import CheckDeclared, ServedProject, ThirdPartyRestChecks

_DECLARATIONS = "app.rest declarations"
_EVERY_WRITE = "(POST, '/orders'), (POST, '/parcels/'), (POST, '/refunds'), (POST, '/yaml-orders')"
_ORDERS_FUNCTION = {"trigger": {"source": "http", "interfaces": ["OrdersApi"]}}
_REFUNDS_FUNCTION = {"trigger": {"source": "http", "interfaces": ["RefundsApi"]}}
_LAMBDA_ORDERS = {"handler": "acme.handler", "functions": {"orders": _ORDERS_FUNCTION}}
_LAMBDA_ORDERS_AND_REFUNDS = {
    "handler": "acme.handler",
    "functions": {"orders": _ORDERS_FUNCTION, "refunds": _REFUNDS_FUNCTION},
}
_HTTP_PINGS = {"trigger": {"source": "http", "interfaces": ["Pings", "SamePings"]}}


class Ping(UseCase[Any, str]):
    async def execute(self) -> str:
        return "pong"


class CreatePing(UseCase[Any, str | Created[str]]):
    async def execute(self) -> str | Created[str]:
        return "pong"


class ReadMine(UseCase[Any, str]):
    async def execute(self, caller: Identity = Caller()) -> str:
        return caller.subject


class ReadItems(UseCase[Any, str]):
    async def execute(self, item_id: list[int]) -> str:
        return ""


class Unscanned(BaseModel):
    __tablename__ = "served_route_check_unscanned"

    id: int = ColumnField(primary_key=True)


_PING = make(RestRoute, use_case=Ping, method="GET", path="")


class NoMethod(RestInterface[str]):
    prefix = "/pings"
    routes = (make(RestRoute, use_case=Ping, method="", path=""),)


class CreatedTwice(RestInterface[str]):
    prefix = "/pings"
    routes = (make(RestRoute, use_case=CreatePing, method="POST", path="", status_code=201),)


class PublicWithRoles(RestInterface[str]):
    prefix = "/pings"
    routes = (
        make(RestRoute, use_case=Ping, method="GET", path="", public=True, requires_roles=("a",)),
    )


class PublicWithCaller(RestInterface[str]):
    prefix = "/pings"
    routes = (make(RestRoute, use_case=ReadMine, method="GET", path="", public=True),)


class NoRoutes(RestInterface[str]):
    prefix = "/pings"


class PlaceholderPrefix(RestInterface[str]):
    prefix = "/{tenant}"
    routes = (_PING,)


class DuplicateRoute(RestInterface[str]):
    prefix = "/pings"
    routes = (_PING, _PING)


class UnscannedCrud(RestInterface[Unscanned]):
    prefix = "/unscanned"
    auto = True


class Pings(RestInterface[str]):
    prefix = "/pings"
    routes = (_PING,)


class SamePings(RestInterface[str]):
    prefix = "/pings"
    routes = (_PING,)


class ListPathItems(RestInterface[str]):
    prefix = "/items"
    routes = (make(RestRoute, use_case=ReadItems, method="GET", path="/{item_id}"),)


_REFUSALS = [
    pytest.param((NoMethod,), {}, _DECLARATIONS, "is missing 'method'.", id="no-method"),
    pytest.param(
        (CreatedTwice,), {}, _DECLARATIONS, "returns Created, which answers 201", id="201-created"
    ),
    pytest.param(
        (PublicWithRoles,), {}, _DECLARATIONS, "is public and requires roles", id="public-roles"
    ),
    pytest.param(
        (PublicWithCaller,), {}, _DECLARATIONS, "a public route has no caller", id="public-caller"
    ),
    pytest.param((NoRoutes,), {}, _DECLARATIONS, "'routes' is empty.", id="no-routes"),
    pytest.param(
        (PlaceholderPrefix,), {}, _DECLARATIONS, "contains a path placeholder", id="prefix"
    ),
    pytest.param((DuplicateRoute,), {}, _DECLARATIONS, "duplicate route", id="duplicate"),
    pytest.param(
        (UnscannedCrud,), {}, _DECLARATIONS, "which discovery did not find", id="unknown-model"
    ),
    pytest.param(
        (Pings,),
        {"rest": {**NO_DOCS, "disable_routes": [{"method": "GET", "path": "/nope"}]}},
        "app.rest",
        "app.rest.disable_routes names (GET, '/nope')",
        id="disabled-unknown",
    ),
    pytest.param(
        (Pings, SamePings),
        {"lambda": {"functions": {"api": _HTTP_PINGS}}},
        "lambda.functions.api",
        "route (GET, '/pings') is declared twice",
        id="one-key-twice",
    ),
    pytest.param(
        (ListPathItems,), {}, _DECLARATIONS, "path parameter 'item_id' is annotated", id="path"
    ),
]


class TestDeclarationsAtCheck:
    @pytest.mark.parametrize(("classes", "sections", "where", "refusal"), _REFUSALS)
    def test_a_declaration_start_up_refuses_is_refused_where_it_is_written(
        self,
        check_declared: CheckDeclared,
        classes: tuple[type, ...],
        sections: dict[str, Any],
        where: str,
        refusal: str,
    ) -> None:
        with pytest.raises(RestDeclarationRefused) as raised:
            check_declared(*classes, **sections)

        assert str(raised.value) == f"{where} cannot be composed: {raised.value.__cause__}"
        assert refusal in str(raised.value)

    def test_silencing_the_public_write_warning_keeps_the_refusal(
        self, check_declared: CheckDeclared
    ) -> None:
        with pytest.raises(RestDeclarationRefused, match="is missing 'method'"):
            check_declared(NoMethod, checks={"silenced": [PUBLIC_WRITE_CHECK]})

    def test_a_process_leaving_out_app_rest_reads_no_declaration(
        self, check_declared: CheckDeclared
    ) -> None:
        report = check_declared(NoMethod, excluded=("app.rest",))

        assert report.checked == ()

    def test_a_malformed_yaml_interface_keeps_its_own_text(
        self, check_declared: CheckDeclared
    ) -> None:
        interfaces = {
            "broken": {
                "prefix": "/broken",
                "routes": [{"use_case": "acme:Nothing", "method": "GET", "path": ""}],
            }
        }

        with pytest.raises(RestInterfaceConfigError) as raised:
            check_declared(rest={**NO_DOCS, "interfaces": interfaces})

        assert str(raised.value).startswith("app.rest.interfaces")


class TestPublicWrites:
    @pytest.mark.parametrize(
        ("document", "listed"),
        [
            pytest.param({}, _EVERY_WRITE, id="python-yaml-autocrud"),
            pytest.param(
                {"app": {"entry": "fastapi"}, "lambda": _LAMBDA_ORDERS},
                _EVERY_WRITE,
                id="served-twice-listed-once",
            ),
            pytest.param(
                {"rest": {"disable_routes": [{"method": "POST", "path": "/orders"}]}},
                "(POST, '/parcels/'), (POST, '/refunds'), (POST, '/yaml-orders')",
                id="disabled",
            ),
            pytest.param({"lambda": _LAMBDA_ORDERS}, "(POST, '/orders')", id="unlisted"),
            pytest.param(
                {"lambda": _LAMBDA_ORDERS_AND_REFUNDS},
                "(POST, '/orders'), (POST, '/refunds')",
                id="two-functions",
            ),
        ],
    )
    def test_loom_check_lists_each_public_write_every_served_api_serves(
        self, served_project: ServedProject, document: dict[str, Any], listed: str
    ) -> None:
        project = served_project(**document)

        report = project.checks.run(CheckScope.declared_by(project.config))

        assert self._warned(report) == [f"the API answers without credentials on {listed}."]

    def test_a_function_starting_lists_only_its_own_public_writes(
        self, served_project: ServedProject
    ) -> None:
        project = served_project(**{"lambda": _LAMBDA_ORDERS_AND_REFUNDS})
        recipe = LambdaRuntime(function="refunds").recipe(project)

        report = project.checks.run(recipe.check_scope)

        assert self._warned(report) == [
            "the API answers without credentials on (POST, '/refunds')."
        ]

    @pytest.mark.parametrize(
        ("act", "environment", "reads"),
        [
            pytest.param(
                lambda project: project.checks.run(CheckScope.declared_by(project.config)),
                Environment.TEST,
                (1, ["third-party"]),
                id="loom-check",
            ),
            pytest.param(
                lambda project: phases.plan(project, FastAPIRuntime()),
                Environment.PRODUCTION,
                (1, ["third-party"]),
                id="deployed",
            ),
            pytest.param(
                lambda project: phases.plan(project, FastAPIRuntime()),
                Environment.DEVELOPMENT,
                (1, []),
                id="development",
            ),
        ],
    )
    def test_the_declarations_are_read_once_per_process(
        self,
        served_project: ServedProject,
        rest_route_reads: list[RestRoutes],
        third_party_rest_checks: ThirdPartyRestChecks,
        act: Callable[[Project], object],
        environment: Environment,
        reads: tuple[int, list[str]],
    ) -> None:
        project = served_project(
            app={"entry": "fastapi"},
            environment=environment,
            installed=third_party_rest_checks.installed,
        )

        act(project)

        assert (len(rest_route_reads), third_party_rest_checks.calls) == reads

    @staticmethod
    def _warned(report: DeployReport) -> list[str]:
        return [result.message for result in report.results if result.id == PUBLIC_WRITE_CHECK]
