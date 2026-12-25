"""What ``compile`` and ``loom check`` refuse on a table routed to a store."""

from __future__ import annotations

from collections.abc import Mapping
from functools import partial
from typing import Annotated

import pytest

from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import String
from loom.etl.checks import CHECKS
from loom.etl.compiler import ETLCompilationError, ETLCompiler
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.engines.polars.engine import PolarsETLEngine
from loom.etl.pipeline import ETLPipeline, ETLProcess, ETLStep
from loom.etl.ports import StoreConnector
from loom.etl.storage._routing import TableRouting
from tests.helpers.deploy_checks import DeployReportFactory
from tests.unit.etl.doubles import RunDateIgnoredParams

from .conftest import UNRESOLVABLE_STORE

_POLARS = PolarsETLEngine.store_connectors


class _Tenanted(BaseModel, RowScoped):
    __tablename__ = "shop.order"
    id: Annotated[int, ColumnField(primary_key=True)]
    tenant: str = ScopedField(String(36), primary_key=True, scope="tenant")


class _Read(ETLStep[RunDateIgnoredParams]):
    orders = FromTable("shop.order")
    target = IntoTable("mart.order").replace()

    def execute(self, params: RunDateIgnoredParams, *, orders: object) -> object:  # type: ignore[override]
        return orders


class _ReadScoped(_Read):
    orders = FromTable(_Tenanted)


class _Write(ETLStep[RunDateIgnoredParams]):
    target = IntoTable("shop.order").append()

    def execute(self, params: RunDateIgnoredParams) -> object:  # type: ignore[override]
        return None


class _Process(ETLProcess[RunDateIgnoredParams]):
    steps = [_Write]


class _Writing(ETLPipeline[RunDateIgnoredParams]):
    processes = [_Process]


class TestRoutedRefusals:
    def test_a_routed_table_is_read(self, routed: TableRouting) -> None:
        compiler = ETLCompiler(routing=routed, store_connectors=PolarsETLEngine.store_connectors)

        plan = compiler.compile_step(_Read)

        assert plan.name == "_Read"

    @pytest.mark.parametrize(
        ("step", "connectors", "message"),
        [
            pytest.param(
                _Write,
                _POLARS,
                "_Write: table 'shop.order' is routed to store 'default', which does not accept",
                id="write",
            ),
            pytest.param(
                _Read,
                {},
                "_Read: table 'shop.order' is routed to store 'default', and the engine of the "
                "run has no connector for backend 'sqlalchemy'",
                id="engine-without-connector",
            ),
            pytest.param(
                _ReadScoped,
                _POLARS,
                "its model is RowScoped",
                id="row-scoped",
            ),
        ],
    )
    def test_refuses_the_step_naming_table_and_store(
        self,
        routed: TableRouting,
        step: type[ETLStep[RunDateIgnoredParams]],
        connectors: Mapping[str, type[StoreConnector]],
        message: str,
    ) -> None:
        compiler = ETLCompiler(routing=routed, store_connectors=connectors)

        with pytest.raises(ETLCompilationError, match=message):
            compiler.compile_step(step)

    @pytest.mark.parametrize(
        ("store", "message"),
        [
            pytest.param("default", "which does not accept this write", id="write"),
            pytest.param(
                "${oc.env:LOOM_TEST_UNSET_STORE,default}",
                "which does not accept this write",
                id="store-from-the-environment",
            ),
            pytest.param("erp", "needs stores.erp, which is not declared", id="undeclared"),
        ],
    )
    def test_loom_check_reports_the_route_without_resolving_a_secret(
        self,
        deploy_report: DeployReportFactory,
        store: str,
        message: str,
    ) -> None:
        config = ConfigContext.from_dict(
            {
                "stores": {"default": UNRESOLVABLE_STORE},
                "storage": {
                    "tables": [
                        {"name": "shop.order", "store": store},
                        {"name": "lake", "path": {"uri": "${oc.env:LOOM_TEST_UNSET_URI}"}},
                    ]
                },
            }
        )
        scan = partial(AppComponents.from_classes, (_Writing,))

        (result,) = deploy_report(config, scan=scan, application=CHECKS).results

        assert message in result.message
