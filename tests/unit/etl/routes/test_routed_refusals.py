"""What ``compile`` and ``loom check`` refuse on a table routed to a store."""

from __future__ import annotations

from collections.abc import Mapping
from functools import partial
from types import new_class
from typing import Annotated

import pytest

from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.core.model import Audited, BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import String
from loom.core.schema import SchemaMode
from loom.etl.checks import CHECKS
from loom.etl.compiler import ETLCompilationError, ETLCompiler
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.engines.polars.engine import PolarsETLEngine
from loom.etl.pipeline import ETLPipeline, ETLProcess, ETLStep
from loom.etl.ports import StoreConnector
from loom.etl.storage._routing import TableRouting
from loom.stores.mongo import MongoCollection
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


class _Incidence(BaseModel):
    __tablename__ = "shop.order"
    __table__ = MongoCollection(rename="camel")
    id: Annotated[str, ColumnField(primary_key=True)]
    car_license: str
    plate: str


class _Misnamed(_Incidence):
    __tablename__ = "shop.order"
    __table__ = MongoCollection(field_names={"colour": "c"})


class _Doubled(_Incidence):
    __tablename__ = "shop.order"
    __table__ = MongoCollection(rename="camel", field_names={"plate": "carLicense"})


class _ReadMongo(_Read):
    orders = FromTable(_Incidence)


class _ReadMisnamed(_Read):
    orders = FromTable(_Misnamed)


class _ReadDoubled(_Read):
    orders = FromTable(_Doubled)


class _WriteMongo(_Write):
    target = IntoTable(_Incidence).append()


class _AuditedOrder(BaseModel, Audited):
    __tablename__ = "shop.order"
    id: Annotated[int, ColumnField(primary_key=True)]


class _Upsert(_Write):
    target = IntoTable("shop.order").upsert(keys=("id",), delete_flag="gone")


class _UpsertByDay(_Write):
    target = IntoTable("shop.order").upsert(keys=("id",), partitions=("day",))


class _UpsertEvolving(_Write):
    target = IntoTable("shop.order").upsert(keys=("id",), schema_mode=SchemaMode.EVOLVE)


class _UpsertOverwriting(_Write):
    target = IntoTable("shop.order").upsert(keys=("id",), schema_mode=SchemaMode.OVERWRITE)


class _UpsertAudited(_Write):
    target = IntoTable(_AuditedOrder).upsert(keys=("id",))


class TestUpsertOptions:
    def test_a_postgres_route_accepts_an_upsert(self, routed: TableRouting) -> None:
        compiler = ETLCompiler(routing=routed, store_connectors=_POLARS)

        assert compiler.compile_step(_Upsert).name == "_Upsert"

    @pytest.mark.parametrize(
        ("step", "message"),
        [
            pytest.param(_UpsertByDay, "partitions=", id="partitions"),
            pytest.param(_UpsertEvolving, "schema_mode=EVOLVE", id="evolve"),
            pytest.param(_UpsertOverwriting, "schema_mode=OVERWRITE", id="overwrite"),
            pytest.param(_UpsertAudited, "_AuditedOrder, which is Audited", id="audited"),
        ],
    )
    def test_a_postgres_route_refuses_it(
        self, routed: TableRouting, step: type[ETLStep[RunDateIgnoredParams]], message: str
    ) -> None:
        compiler = ETLCompiler(routing=routed, store_connectors=_POLARS)

        with pytest.raises(ETLCompilationError, match=f"table 'shop.order'.*{message}"):
            compiler.compile_step(step)


class TestModelDeclarations:
    @pytest.mark.parametrize(
        "step",
        [pytest.param(_ReadMongo, id="declared"), pytest.param(_Read, id="without-model")],
    )
    def test_a_mongo_route_accepts_it(
        self, mongo_routed: TableRouting, step: type[ETLStep[RunDateIgnoredParams]]
    ) -> None:
        compiler = ETLCompiler(routing=mongo_routed, store_connectors=_POLARS)

        assert compiler.compile_step(step).name == step.__name__

    @pytest.mark.parametrize(
        ("step", "backend", "message"),
        [
            pytest.param(
                _ReadMongo,
                "sqlalchemy",
                "_ReadMongo: table 'shop.order' of store 'default': _Incidence declares "
                "__table__ = MongoCollection",
                id="wrong-store",
            ),
            pytest.param(
                _ReadMongo,
                None,
                "_ReadMongo: table 'shop.order' of the lake: _Incidence declares",
                id="no-store",
            ),
            pytest.param(
                _WriteMongo,
                None,
                "_WriteMongo: table 'shop.order' of the lake: _Incidence declares",
                id="lake-write",
            ),
            pytest.param(
                _ReadMisnamed, "mongo", "names no field of the model: colour", id="unknown-field"
            ),
            pytest.param(_ReadDoubled, "mongo", "two fields read carLicense", id="two-fields"),
            pytest.param(_WriteMongo, "mongo", "does not accept this write", id="write"),
        ],
    )
    def test_loom_check_reports_it(
        self,
        deploy_report: DeployReportFactory,
        step: type[ETLStep[RunDateIgnoredParams]],
        backend: str | None,
        message: str,
    ) -> None:
        tables = [{"name": "shop.order", "store": "default"}] if backend else []
        config = ConfigContext.from_dict(
            {
                "stores": {"default": {"backend": backend or "mongo"}},
                "storage": {"tables": tables},
            },
            environment="local",
        )
        pipeline = self._checking(step)
        scan = partial(AppComponents.from_classes, (pipeline,))

        (result,) = deploy_report(config, scan=scan, application=CHECKS).results

        assert message in result.message

    @staticmethod
    def _checking(
        step: type[ETLStep[RunDateIgnoredParams]],
    ) -> type[ETLPipeline[RunDateIgnoredParams]]:
        """A pipeline of *step* alone."""
        process = new_class(
            "_Checked",
            (ETLProcess[RunDateIgnoredParams],),
            exec_body=lambda namespace: namespace.update(steps=[step]),
        )
        return new_class(
            "_Checking",
            (ETLPipeline[RunDateIgnoredParams],),
            exec_body=lambda namespace: namespace.update(processes=[process]),
        )

    def test_a_compiler_that_knows_no_route_accepts_it(self) -> None:
        assert ETLCompiler().compile_step(_ReadMongo).name == "_ReadMongo"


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
