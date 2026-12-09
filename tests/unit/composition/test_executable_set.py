"""Every composition of one application can execute the same use cases; only exposure differs."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.celery.runtime import CeleryRuntime
from loom.composition import Project, Runtime
from loom.core.stores.repository.query import QuerySpec
from loom.core.use_case.invoker import ApplicationInvoker
from loom.rest.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.testing import LambdaTestClient

_REGISTRY_KEYS = (
    "catalogue-stock",
    "catalogue-tally",
    "customer:create",
    "customer:delete",
    "customer:get",
    "customer:list",
    "customer:update",
    "product:get",
    "product:list",
)
"""The scanned, job and generated keys; ``customer:list`` is disabled, ``product:create`` absent."""

_COMPOSITIONS = pytest.mark.parametrize(
    "runtime",
    [
        pytest.param(FastAPIRuntime, id="fastapi"),
        pytest.param(lambda: LambdaRuntime(function="orders"), id="lambda-http-orders"),
        pytest.param(lambda: LambdaRuntime(function="catalogue"), id="lambda-http-catalogue"),
        pytest.param(lambda: LambdaRuntime(function="worker"), id="lambda-jobs"),
        pytest.param(lambda: LambdaRuntime(function="notify"), id="lambda-event"),
        pytest.param(CeleryRuntime, id="celery"),
    ],
)

_PRODUCTS = {"query": QuerySpec(), "profile": "default"}

_MOUNTS = {
    "orders": {"/orders/count": 200, "/products/": 404, "/ping/": 404},
    "catalogue": {"/orders/count": 404, "/products/": 200, "/customers/": 405, "/ping/": 200},
}
"""The status of a GET per path: each HTTP function mounts only its interfaces."""


class TestExecutableSet:
    @_COMPOSITIONS
    def test_every_composition_holds_the_same_registry(
        self, catalogue_project: Project, runtime: Callable[[], Runtime]
    ) -> None:
        application = catalogue_project.compose(runtime())

        assert application.kernel.registry.keys() == _REGISTRY_KEYS

    @pytest.mark.parametrize("function", list(_MOUNTS))
    def test_an_http_function_mounts_only_its_interfaces(
        self, mount_function: Callable[[str], LambdaTestClient], function: str
    ) -> None:
        client = mount_function(function)

        assert {path: client.request("GET", path).status_code for path in _MOUNTS[function]} == (
            _MOUNTS[function]
        )

    @pytest.mark.parametrize(
        "runtime",
        [
            pytest.param(lambda: LambdaRuntime(function="orders"), id="lambda-http-orders"),
            pytest.param(lambda: LambdaRuntime(function="worker"), id="lambda-jobs"),
            pytest.param(CeleryRuntime, id="celery"),
        ],
    )
    async def test_an_unexposed_operation_runs_by_key_and_from_a_job(
        self, catalogue_project: Project, runtime: Callable[[], Runtime]
    ) -> None:
        application = catalogue_project.compose(runtime())
        invoker = application.kernel.container.resolve(ApplicationInvoker)

        async with application.running():
            await invoker.invoke_name("catalogue-stock", payload={"name": "Lamp"})
            page = await invoker.invoke_name("product:list", params=_PRODUCTS)
            tally = await invoker.invoke_name("catalogue-tally")

        assert ([product.name for product in page.items], tally) == (["Lamp"], 1)

    @pytest.mark.parametrize(
        "functions",
        [("orders", "catalogue"), ("catalogue", "orders")],
        ids=["orders-first", "catalogue-first"],
    )
    def test_two_groupings_in_one_process_share_keys_and_mount_apart(
        self,
        catalogue_project: Project,
        mount_function: Callable[[str], LambdaTestClient],
        functions: tuple[str, str],
    ) -> None:
        clients = {function: mount_function(function) for function in functions}
        keys = [
            catalogue_project.compose(LambdaRuntime(function=function)).kernel.registry.keys()
            for function in functions
        ]

        assert keys == [_REGISTRY_KEYS, _REGISTRY_KEYS]
        assert {
            function: {path: client.request("GET", path).status_code for path in _MOUNTS[function]}
            for function, client in clients.items()
        } == {function: _MOUNTS[function] for function in functions}
