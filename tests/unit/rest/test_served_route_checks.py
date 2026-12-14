"""``loom check`` reads the REST declarations start-up reads, and warns on public writes.

A declaration start-up refuses is one ``UncomposableDeclaration`` at
``loom check``, naming where it is written. ``loom.rest.W002`` lists every
public route that changes state: every served API's at ``loom check``, the
running process's at start-up.
"""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.checks import CheckResult, CheckScope, DeployReport
from loom.core.config import ConfigContext, ConfigError
from loom.core.discovery.base import AppComponents
from loom.core.identity import Identity
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.markers import Caller
from loom.core.use_case.outcome import Created
from loom.core.use_case.use_case import UseCase
from loom.rest.checks import PUBLIC_WRITE_CHECK
from loom.rest.config import RestInterfaceConfigError
from loom.rest.model import RestInterface, RestRoute
from loom.rest.selection import UncomposableDeclaration
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.testing import make
from tests.helpers.composition import AMBIGUOUS_INTERFACE, NO_DOCS, UNKNOWN_INTERFACE
from tests.helpers.deploy_checks import DeployReportFactory
from tests.helpers.lambda_jobs import jobs_trigger
from tests.unit.rest.doubles import GET_USER, GetUserUseCase, RestInterfaceFactory, ServedProject

_DECLARATIONS = "app.rest declarations"
_EVERY_WRITE = (
    "(DELETE, '/refunds'), (PATCH, '/parcels/{id}'), (POST, '/orders'), "
    "(POST, '/parcels/'), (PUT, '/yaml-orders')"
)
_ORDERS_FUNCTION = {"trigger": {"source": "http", "interfaces": ["OrdersApi"]}}
_REFUNDS_FUNCTION = {"trigger": {"source": "http", "interfaces": ["RefundsApi"]}}
_LAMBDA_ORDERS = {"handler": "acme.handler", "functions": {"orders": _ORDERS_FUNCTION}}
_LAMBDA_ORDERS_AND_REFUNDS = {
    "handler": "acme.handler",
    "functions": {"orders": _ORDERS_FUNCTION, "refunds": _REFUNDS_FUNCTION},
}
_LAMBDA_JOBS_ONLY = {
    "handler": "acme.handler",
    "functions": {"worker": {"trigger": jobs_trigger()}},
}
_HTTP_PINGS = {"trigger": {"source": "http", "interfaces": ["Pings", "SamePings"]}}
_APP = {"name": "acme", "rest": NO_DOCS}
_API_INTERFACES = r"lambda\.functions\.api\.trigger\.interfaces"
_PUBLIC_WRITE_HINT = (
    f"remove 'public' from each route that changes state, or list {PUBLIC_WRITE_CHECK} "
    "under checks.silenced when every one is meant to be public."
)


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


_NO_METHOD = make(RestRoute, use_case=GetUserUseCase, method="", path="")


class UnscannedCrud(RestInterface[Unscanned]):
    prefix = "/unscanned"
    auto = True


class Pings(RestInterface[str]):
    prefix = "/pings"
    routes = (GET_USER,)


class SamePings(RestInterface[str]):
    prefix = "/pings"
    routes = (GET_USER,)


_FAULTY_INTERFACES = [
    pytest.param((_NO_METHOD,), {}, "is missing 'method'.", id="no-method"),
    pytest.param(
        (make(RestRoute, use_case=CreatePing, method="POST", path="", status_code=201),),
        {},
        "returns Created, which answers 201",
        id="201-created",
    ),
    pytest.param(
        (
            make(
                RestRoute,
                use_case=GetUserUseCase,
                method="GET",
                path="",
                public=True,
                requires_roles=("a",),
            ),
        ),
        {},
        "is public and requires roles",
        id="public-roles",
    ),
    pytest.param(
        (make(RestRoute, use_case=ReadMine, method="GET", path="", public=True),),
        {},
        "a public route has no caller",
        id="public-caller",
    ),
    pytest.param((), {}, "'routes' is empty.", id="no-routes"),
    pytest.param((GET_USER,), {"prefix": "/{tenant}"}, "contains a path placeholder", id="prefix"),
    pytest.param((GET_USER, GET_USER), {}, "duplicate route", id="duplicate"),
    pytest.param(
        (make(RestRoute, use_case=ReadItems, method="GET", path="/{item_id}"),),
        {},
        "path parameter 'item_id' is annotated",
        id="path",
    ),
]

_REFUSED_SELECTIONS = [
    pytest.param(
        (UnscannedCrud,),
        {"app": _APP},
        _DECLARATIONS,
        "which discovery did not find",
        id="unknown-model",
    ),
    pytest.param(
        (Pings,),
        {
            "app": {
                **_APP,
                "rest": {**NO_DOCS, "disable_routes": [{"method": "GET", "path": "/nope"}]},
            }
        },
        "app.rest",
        "app.rest.disable_routes names (GET, '/nope')",
        id="disabled-unknown",
    ),
    pytest.param(
        (Pings, SamePings),
        {"app": _APP, "lambda": {"functions": {"api": _HTTP_PINGS}}},
        "lambda.functions.api",
        "route (GET, '/pings') is declared twice",
        id="one-key-twice",
    ),
]


class TestDeclarationsAtCheck:
    @pytest.mark.parametrize(("routes", "attrs", "refusal"), _FAULTY_INTERFACES)
    def test_a_faulty_interface_is_refused_where_the_declarations_are_read(
        self,
        deploy_report: DeployReportFactory,
        rest_interface: RestInterfaceFactory,
        routes: tuple[RestRoute, ...],
        attrs: dict[str, Any],
        refusal: str,
    ) -> None:
        config = ConfigContext.from_dict({"app": _APP})
        interface = rest_interface(*routes, **attrs)

        with pytest.raises(UncomposableDeclaration) as raised:
            deploy_report(
                config,
                scan=lambda: AppComponents.from_classes((interface,)),
                scope=CheckScope.declared_by(config),
            )

        self._assert_refused_at(raised.value, _DECLARATIONS, refusal)

    @pytest.mark.parametrize(("classes", "document", "where", "refusal"), _REFUSED_SELECTIONS)
    def test_a_selection_start_up_refuses_is_refused_where_it_is_written(
        self,
        deploy_report: DeployReportFactory,
        classes: tuple[type, ...],
        document: dict[str, Any],
        where: str,
        refusal: str,
    ) -> None:
        config = ConfigContext.from_dict(document)

        with pytest.raises(UncomposableDeclaration) as raised:
            deploy_report(
                config,
                scan=lambda: AppComponents.from_classes(classes),
                scope=CheckScope.declared_by(config),
            )

        self._assert_refused_at(raised.value, where, refusal)

    @pytest.mark.parametrize(
        ("interfaces", "refusal"),
        [
            pytest.param(["MissingInterface"], UNKNOWN_INTERFACE, id="unknown"),
            pytest.param(["ItemInterface"], AMBIGUOUS_INTERFACE, id="ambiguous"),
        ],
    )
    def test_an_http_function_naming_no_single_interface_is_refused_as_at_start_up(
        self,
        deploy_report: DeployReportFactory,
        rest_interface: RestInterfaceFactory,
        interfaces: list[str],
        refusal: str,
    ) -> None:
        function = {"trigger": {"source": "http", "interfaces": interfaces}}
        config = ConfigContext.from_dict({"app": _APP, "lambda": {"functions": {"api": function}}})
        found = (
            rest_interface(GET_USER, prefix="/items", name="ItemInterface"),
            rest_interface(GET_USER, prefix="/more-items", name="ItemInterface"),
        )

        with pytest.raises(ConfigError, match=rf"^{_API_INTERFACES} names {refusal}"):
            deploy_report(
                config,
                scan=lambda: AppComponents.from_classes(found),
                scope=CheckScope.declared_by(config),
            )

    def test_silencing_the_public_write_warning_keeps_the_refusal(
        self, deploy_report: DeployReportFactory, rest_interface: RestInterfaceFactory
    ) -> None:
        config = ConfigContext.from_dict(
            {"app": _APP, "checks": {"silenced": [PUBLIC_WRITE_CHECK]}}
        )
        interface = rest_interface(_NO_METHOD)

        with pytest.raises(UncomposableDeclaration, match="is missing 'method'"):
            deploy_report(
                config,
                scan=lambda: AppComponents.from_classes((interface,)),
                scope=CheckScope.declared_by(config),
            )

    def test_a_process_leaving_out_app_rest_reads_no_declaration(
        self, deploy_report: DeployReportFactory, rest_interface: RestInterfaceFactory
    ) -> None:
        config = ConfigContext.from_dict({"app": _APP})
        interface = rest_interface(_NO_METHOD)

        report = deploy_report(
            config,
            scan=lambda: AppComponents.from_classes((interface,)),
            scope=CheckScope.declared_by(config, excluded=("app.rest",)),
        )

        assert report.checked == ()

    def test_a_malformed_yaml_interface_keeps_its_own_text(
        self, deploy_report: DeployReportFactory
    ) -> None:
        interfaces = {
            "broken": {
                "prefix": "/broken",
                "routes": [{"use_case": "acme:Nothing", "method": "GET", "path": ""}],
            }
        }
        config = ConfigContext.from_dict(
            {"app": {**_APP, "rest": {**NO_DOCS, "interfaces": interfaces}}}
        )

        with pytest.raises(RestInterfaceConfigError) as raised:
            deploy_report(config, scope=CheckScope.declared_by(config))

        assert str(raised.value).startswith("app.rest.interfaces")

    @staticmethod
    def _assert_refused_at(refused: UncomposableDeclaration, where: str, refusal: str) -> None:
        assert str(refused) == f"{where} cannot be composed: {refused.__cause__}"
        assert refusal in str(refused)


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
                "(DELETE, '/refunds'), (PATCH, '/parcels/{id}'), (POST, '/parcels/'), "
                "(PUT, '/yaml-orders')",
                id="disabled",
            ),
            pytest.param({"lambda": _LAMBDA_ORDERS}, "(POST, '/orders')", id="unlisted"),
            pytest.param(
                {"lambda": _LAMBDA_ORDERS_AND_REFUNDS},
                "(DELETE, '/refunds'), (POST, '/orders')",
                id="two-functions",
            ),
            pytest.param({"lambda": _LAMBDA_JOBS_ONLY}, _EVERY_WRITE, id="jobs-only"),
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

        assert report.results == (
            CheckResult(
                id=PUBLIC_WRITE_CHECK,
                message="the API answers without credentials on (DELETE, '/refunds').",
                hint=_PUBLIC_WRITE_HINT,
            ),
        )

    @staticmethod
    def _warned(report: DeployReport) -> list[str]:
        return [result.message for result in report.results if result.id == PUBLIC_WRITE_CHECK]
