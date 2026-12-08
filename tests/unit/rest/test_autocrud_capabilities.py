"""Capability gate for auto-CRUD interfaces at bootstrap.

The routes an interface mounts depend on the capabilities of the repository
class that will serve its model: the explicit ``repository_for`` class, else
the backend's default repository type.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import msgspec
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import loom.core.stores.repository as repository_package
from loom.composition import Application
from loom.core.bootstrap import BootstrapError
from loom.core.di.container import LoomContainer, ResolutionError
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import InvalidUse, UnsupportedQuery
from loom.core.model import BaseModel, ColumnField
from loom.core.observability.observability import Observability
from loom.core.stores.repository import BulkCreatable, Creatable, Listable, OnConflict, Readable
from loom.core.stores.repository.registration import classify_key
from loom.core.stores.repository.registry import repository_for
from loom.core.use_case.constants import KEY_SEPARATOR, CrudOp
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.registry import model_entity_key
from loom.core.use_case.use_case import UseCase
from loom.rest.autocrud import GeneratedCrud
from loom.rest.compiler import RestInterfaceCompiler
from loom.rest.fastapi._errors import register_error_handlers
from loom.rest.fastapi.auto import create_app
from loom.rest.fastapi.router import FastAPIRouter
from loom.rest.fastapi.runtime import FastAPIRuntime
from loom.rest.model import RestApiDefaults, RestInterface, RestRoute
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from loom.testing import make
from tests.unit.rest._composition import SQLITE_STORE, dynamodb_store
from tests.unit.rest._fixture_app import write_project
from tests.unit.rest.doubles import ListingProjectFactory

if TYPE_CHECKING:
    from tests.unit.rest.conftest import InstallCapabilityDiscovery

_DYNAMODB_STORE = dynamodb_store("capability_records")
ComposeRest = Callable[[Mapping[str, object]], Application]
_KEY_OPS = {CrudOp.GET, CrudOp.CREATE, CrudOp.UPDATE, CrudOp.DELETE}


class CapabilityRecord(BaseModel):
    __tablename__ = "capability_records_fixture"

    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=50)


class OtherRecord(BaseModel):
    __tablename__ = "other_records_fixture"

    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=50)


class BulkOnlyRecord(BaseModel):
    __tablename__ = "bulk_only_records_fixture"

    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=50)


@repository_for(BulkOnlyRecord)
class _BulkOnlyRepository(BulkCreatable[BulkOnlyRecord]):
    async def create_many(
        self, data: Sequence[msgspec.Struct], *, on_conflict: OnConflict = OnConflict.ERROR
    ) -> tuple[BulkOnlyRecord, ...]:  # pragma: no cover - never invoked
        raise AssertionError("not exercised")


class ReadCreateRecord(BaseModel):
    __tablename__ = "read_create_records_fixture"

    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=50)


@repository_for(ReadCreateRecord)
class _ReadCreateRepository(Creatable[ReadCreateRecord], Readable[ReadCreateRecord]):
    async def get_by_id(
        self, obj_id: Any, profile: str = "default"
    ) -> ReadCreateRecord | None:  # pragma: no cover - never invoked
        raise AssertionError("not exercised")

    async def get_by(
        self, field: str, value: Any, profile: str = "default"
    ) -> ReadCreateRecord | None:  # pragma: no cover - never invoked
        raise AssertionError("not exercised")

    async def create(self, data: msgspec.Struct) -> ReadCreateRecord:  # pragma: no cover
        raise AssertionError("not exercised")


class TestSupportedOpsFollowTheRegisteredRepository:
    def test_a_bulk_only_repository_yields_no_route(self) -> None:
        assert GeneratedCrud(BulkOnlyRecord).routes(()) == ()

    def test_ops_come_from_the_capabilities_in_declaration_order(self) -> None:
        routes = GeneratedCrud(ReadCreateRecord).routes(())
        assert tuple(GeneratedCrud.crud_op_of(route.use_case) for route in routes) == (
            CrudOp.CREATE,
            CrudOp.GET,
        )


class TestDefaultInclude:
    @staticmethod
    def _operations(interface: type[RestInterface[Any]]) -> set[CrudOp | None]:
        return {GeneratedCrud.crud_op_of(route.use_case) for route in interface.routes}

    def test_dynamodb_mounts_only_the_key_operations(
        self, discover: InstallCapabilityDiscovery, compose_rest: ComposeRest
    ) -> None:
        class RecordsOnDynamo(RestInterface[CapabilityRecord]):
            prefix = "/records"
            auto = True

        discover(RecordsOnDynamo)

        compose_rest(_DYNAMODB_STORE)

        assert self._operations(RecordsOnDynamo) == _KEY_OPS

    def test_booting_again_on_sqlalchemy_restores_the_list_route(
        self, discover: InstallCapabilityDiscovery, compose_rest: ComposeRest
    ) -> None:
        class RecordsOnBoth(RestInterface[CapabilityRecord]):
            prefix = "/records"
            auto = True

        discover(RecordsOnBoth)

        compose_rest(_DYNAMODB_STORE)
        assert CrudOp.LIST not in self._operations(RecordsOnBoth)

        compose_rest(SQLITE_STORE)
        assert self._operations(RecordsOnBoth) == _KEY_OPS | {CrudOp.LIST}

    def test_a_pruned_use_case_mounted_elsewhere_survives(
        self, discover: InstallCapabilityDiscovery, compose_rest: ComposeRest
    ) -> None:
        """Only a use case no interface mounts any more leaves the application components."""
        shared_list = next(
            r.use_case
            for r in GeneratedCrud(CapabilityRecord).routes(())
            if GeneratedCrud.crud_op_of(r.use_case) is CrudOp.LIST
        )

        class RecordsPruned(RestInterface[CapabilityRecord]):
            prefix = "/records"
            auto = True

        class RecordsListedByHand(RestInterface[str]):
            prefix = "/record-listing"
            routes = (
                make(RestRoute, use_case=shared_list, method="GET", path="/"),
                make(RestRoute, use_case=_LookupByName, method="GET", path="/lookup"),
            )

        class OthersPruned(RestInterface[OtherRecord]):
            prefix = "/others"
            auto = True

        discover(
            RecordsPruned,
            RecordsListedByHand,
            OthersPruned,
            models=(CapabilityRecord, OtherRecord),
        )

        application = compose_rest(_DYNAMODB_STORE)
        discovered = application.discovered

        assert shared_list in discovered.use_cases
        assert _LookupByName in discovered.use_cases
        keys = set(application.kernel.registry.keys())
        assert f"{model_entity_key(CapabilityRecord)}{KEY_SEPARATOR}list" in keys
        assert f"{model_entity_key(OtherRecord)}{KEY_SEPARATOR}list" not in keys
        assert f"{model_entity_key(OtherRecord)}{KEY_SEPARATOR}get" in keys

    def test_no_supported_operation_is_a_compilation_error(
        self, discover: InstallCapabilityDiscovery, compose_rest: ComposeRest
    ) -> None:
        class BulkOnly(RestInterface[BulkOnlyRecord]):
            prefix = "/bulk-only"
            auto = True

        discover(BulkOnly, models=(BulkOnlyRecord,))

        with pytest.raises(RuntimeError, match="BulkOnly") as exc_info:
            compose_rest(SQLITE_STORE)

        message = str(exc_info.value)
        assert "BulkOnlyRecord" in message
        assert "'sqlalchemy'" in message
        assert "'list'" in message
        assert "'get'" in message

    def test_backend_none_is_a_compilation_error(
        self, discover: InstallCapabilityDiscovery, compose_rest: ComposeRest
    ) -> None:
        class RecordsOnNothing(RestInterface[CapabilityRecord]):
            prefix = "/records"
            auto = True

        discover(RecordsOnNothing)

        with pytest.raises(RuntimeError, match="RecordsOnNothing") as exc_info:
            compose_rest({"backend": "none"})

        message = str(exc_info.value)
        assert "CapabilityRecord" in message
        assert "'none'" in message


class TestExplicitInclude:
    def test_registered_repository_wins_over_the_backend_default(
        self, listing_project: ListingProjectFactory
    ) -> None:
        project = listing_project(ReadCreateRecord, SQLAlchemyStorePlugin())

        with pytest.raises(InvalidUse, match="includes 'list' over ReadCreateRecord"):
            FastAPIRuntime().recipe(project)

    @pytest.mark.parametrize(
        "model",
        (ReadCreateRecord, CapabilityRecord),
        ids=("registered", "unregistered"),
    )
    def test_backend_must_declare_a_repository_type(
        self, listing_project: ListingProjectFactory, model: type[BaseModel]
    ) -> None:
        project = listing_project(model, SimpleNamespace(name="incomplete"))

        with pytest.raises(AttributeError, match="repository_type"):
            FastAPIRuntime().recipe(project)

    def test_absent_operation_names_model_op_and_backend(
        self, discover: InstallCapabilityDiscovery, compose_rest: ComposeRest
    ) -> None:
        class RecordListing(RestInterface[CapabilityRecord]):
            prefix = "/records"
            auto = True
            include = ("get", "list")

        discover(RecordListing)

        with pytest.raises(RuntimeError, match="RecordListing") as exc_info:
            compose_rest(_DYNAMODB_STORE)

        message = str(exc_info.value)
        assert "CapabilityRecord" in message
        assert "'list'" in message
        assert "'dynamodb'" in message

    def test_supported_operations_are_kept_as_declared(
        self, discover: InstallCapabilityDiscovery, compose_rest: ComposeRest
    ) -> None:
        class RecordReads(RestInterface[CapabilityRecord]):
            prefix = "/records"
            auto = True
            include = ("get", "create")

        discover(RecordReads)

        compose_rest(_DYNAMODB_STORE)

        assert [GeneratedCrud.crud_op_of(r.use_case) for r in RecordReads.routes] == [
            CrudOp.GET,
            CrudOp.CREATE,
        ]


class TestCrudOpOf:
    def test_maps_every_generated_use_case_to_its_operation(self) -> None:
        ops = [
            GeneratedCrud.crud_op_of(route.use_case)
            for route in GeneratedCrud(CapabilityRecord).routes(())
        ]

        assert ops == list(CrudOp)

    def test_rejects_a_hand_written_use_case(self) -> None:
        class Ping(UseCase[CapabilityRecord, str]):
            async def execute(self) -> str:  # pragma: no cover - never invoked
                return "pong"

        with pytest.raises(ValueError, match="Ping"):
            GeneratedCrud.crud_op_of(Ping)


class _CountRecords(UseCase[Any, int]):
    read_only = True

    def __init__(self, records: Listable[CapabilityRecord]) -> None:
        self._records = records

    async def execute(self) -> int:  # pragma: no cover - never invoked
        return 0


class _CountInterface(RestInterface[int]):
    prefix = "/record-count"
    routes = (make(RestRoute, use_case=_CountRecords, method="GET", path="/"),)


class TestHandWrittenCapabilityDependency:
    def test_fails_at_create_app_on_a_backend_without_it(
        self, tmp_path: Path, discover: InstallCapabilityDiscovery, capability_scan_config: str
    ) -> None:
        discover(_CountInterface)
        config_path = write_project(tmp_path, store=_DYNAMODB_STORE)

        with pytest.raises(BootstrapError, match="_CountRecords") as exc_info:
            create_app(config_path, capability_scan_config)

        assert isinstance(exc_info.value.__cause__, ResolutionError)
        assert "records: Listable[CapabilityRecord]" in str(exc_info.value)

    def test_boots_on_a_backend_that_binds_it(
        self, tmp_path: Path, discover: InstallCapabilityDiscovery, capability_scan_config: str
    ) -> None:
        discover(_CountInterface)
        config_path = write_project(tmp_path, store=SQLITE_STORE)

        assert create_app(config_path, capability_scan_config) is not None


class _EchoRecord(UseCase[CapabilityRecord, str]):
    read_only = True

    async def execute(self) -> str:  # pragma: no cover - never invoked
        return "pong"


class _EchoInterface(RestInterface[str]):
    prefix = "/echo"
    routes = (make(RestRoute, use_case=_EchoRecord, method="GET", path="/"),)


class _LookupByName(UseCase[Any, str]):
    read_only = True

    async def execute(self) -> str:
        raise UnsupportedQuery(
            "only the key 'id' can be queried", backend="dynamodb", model="CapabilityRecord"
        )


class _LookupInterface(RestInterface[str]):
    prefix = "/lookups"
    routes = (make(RestRoute, use_case=_LookupByName, method="GET", path="/"),)


class TestModelBoundUseCaseWithoutARepository:
    def test_model_bound_use_case_on_backend_none_fails_at_create_app(
        self, tmp_path: Path, discover: InstallCapabilityDiscovery, capability_scan_config: str
    ) -> None:
        """The implicit ``main_repo`` has no provider on ``none``; refuse at boot, not per
        request."""
        discover(_EchoInterface)
        config_path = write_project(tmp_path, store={"backend": "none"})

        with pytest.raises(ResolutionError, match="_EchoRecord") as exc_info:
            create_app(config_path, capability_scan_config)

        message = str(exc_info.value)
        assert "main_repo" in message
        assert "CapabilityRecord" in message


class TestUnsupportedQueryResponse:
    def test_unsupported_query_answers_400_with_its_code(
        self,
    ) -> None:
        compiler = UseCaseCompiler()
        compiler.compile(_LookupByName)
        factory = UseCaseFactory(LoomContainer(classify_key=classify_key, implicit=main_repository))
        factory.register(_LookupByName)
        app = FastAPI()
        register_error_handlers(app)
        FastAPIRouter(app, factory, UseCaseExecutor(compiler), Observability.noop()).mount(
            RestInterfaceCompiler(compiler, defaults=make(RestApiDefaults)).compile(
                _LookupInterface
            )
        )
        client = TestClient(app, raise_server_exceptions=False)

        response = client.get("/lookups/")

        assert response.status_code == 400
        body = response.json()["detail"]
        assert body["code"] == "unsupported_query"
        # Which store serves a model is not the client's business.
        assert "dynamodb" not in body["message"]
        assert "CapabilityRecord" in body["message"]


class TestRepositoryPackageNeverRaisesNotImplemented:
    def test_repository_package_never_raises_not_implemented(
        self,
    ) -> None:
        """SC-003: argument-shaped gaps raise ``UnsupportedQuery``, never
        ``NotImplementedError``."""
        root = Path(cast(str, repository_package.__file__)).parent

        offenders = [
            path for path in root.rglob("*.py") if "raise NotImplementedError" in path.read_text()
        ]

        assert offenders == []
