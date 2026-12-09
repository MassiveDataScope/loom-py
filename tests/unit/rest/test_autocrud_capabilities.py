"""Repository contracts of generated and written routes at bootstrap."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest
from fastapi.testclient import TestClient

import loom.core.stores.repository as repository_package
from loom.core.bootstrap import BootstrapError
from loom.core.di.container import ResolutionError
from loom.core.di.graph import DependencyGraphError
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository import Listable
from loom.core.use_case.use_case import UseCase
from loom.http.fastapi.app import create_app
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.helpers.composition import SQLITE_STORE, dynamodb_store, write_project
from tests.unit.rest.doubles import (
    ComposeRest,
    InstallCapabilityDiscovery,
    RestrictedRecord,
)

_DYNAMODB_STORE = dynamodb_store("capability_records")
_LIST_REFUSAL = (
    r"main_repo: Listable\[CapabilityRecord\] is not served by the repository of CapabilityRecord"
)


class CapabilityRecord(BaseModel):
    __tablename__ = "capability_records_fixture"

    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=50)


class RecordInterface(RestInterface[CapabilityRecord]):
    prefix = "/records"
    auto = True


class TestGeneratedContracts:
    @pytest.mark.parametrize(
        ("operation", "contract"),
        [
            ("create", "Creatable"),
            ("get", "Readable"),
            ("list", "Listable"),
            ("update", "Updatable"),
            ("delete", "Deletable"),
        ],
        ids=("create", "get", "list", "update", "delete"),
    )
    def test_a_generated_operation_requires_its_models_repository_contract(
        self,
        discover: InstallCapabilityDiscovery,
        compose_rest: ComposeRest,
        restricted_record: RestrictedRecord,
        operation: str,
        contract: str,
    ) -> None:
        model, interface = restricted_record(operation)
        discover(interface, models=(model,))

        with pytest.raises(
            BootstrapError,
            match=(
                rf"main_repo: {contract}\[restricted_record\.<locals>\.build\.<locals>\.Record\] "
                r"is not served by the repository of "
                r"restricted_record\.<locals>\.build\.<locals>\.Record"
            ),
        ) as raised:
            compose_rest(SQLITE_STORE)

        assert isinstance(raised.value.__cause__, DependencyGraphError)

    def test_default_dynamodb_crud_refuses_the_list_contract(
        self, discover: InstallCapabilityDiscovery, compose_rest: ComposeRest
    ) -> None:
        discover(RecordInterface, models=(CapabilityRecord,))

        with pytest.raises(BootstrapError, match=_LIST_REFUSAL):
            compose_rest(_DYNAMODB_STORE)


class TestCompositionsAreIndependent:
    def test_sql_serves_all_routes_after_dynamodb_refuses(
        self, discover: InstallCapabilityDiscovery, compose_rest: ComposeRest
    ) -> None:
        discover(RecordInterface, models=(CapabilityRecord,))

        with pytest.raises(BootstrapError, match=_LIST_REFUSAL):
            compose_rest(_DYNAMODB_STORE)

        runtime = FastAPIRuntime()
        application = compose_rest(SQLITE_STORE, runtime=runtime)
        with TestClient(runtime.mount(application)) as client:
            create = client.post("/records/", json={"id": 12, "name": "New"})
            get = client.get("/records/12")
            listing = client.get("/records/")
            update = client.patch("/records/12", json={"name": "Updated"})
            delete = client.delete("/records/12")

        assert tuple(
            response.status_code for response in (create, get, listing, update, delete)
        ) == (201, 200, 200, 200, 200)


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
        discover(_CountInterface, models=(CapabilityRecord,))
        config_path = write_project(tmp_path, store=_DYNAMODB_STORE)

        with pytest.raises(BootstrapError, match="_CountRecords") as exc_info:
            create_app(config_path, capability_scan_config)

        assert isinstance(exc_info.value.__cause__, ResolutionError)
        assert "records: Listable[CapabilityRecord]" in str(exc_info.value)

    def test_boots_on_a_backend_that_binds_it(
        self, tmp_path: Path, discover: InstallCapabilityDiscovery, capability_scan_config: str
    ) -> None:
        discover(_CountInterface, models=(CapabilityRecord,))
        config_path = write_project(tmp_path, store=SQLITE_STORE)

        assert create_app(config_path, capability_scan_config) is not None


class _EchoRecord(UseCase[CapabilityRecord, str]):
    read_only = True

    async def execute(self) -> str:  # pragma: no cover - never invoked
        return "pong"


class _EchoInterface(RestInterface[str]):
    prefix = "/echo"
    routes = (make(RestRoute, use_case=_EchoRecord, method="GET", path="/"),)


class TestModelBoundUseCaseWithoutARepository:
    def test_model_bound_use_case_on_backend_none_fails_at_create_app(
        self, tmp_path: Path, discover: InstallCapabilityDiscovery, capability_scan_config: str
    ) -> None:
        """The implicit ``main_repo`` has no provider on ``none``; refuse at boot, not per
        request."""
        discover(_EchoInterface, models=(CapabilityRecord,))
        config_path = write_project(tmp_path, store={"backend": "none"})

        with pytest.raises(ResolutionError, match="_EchoRecord") as exc_info:
            create_app(config_path, capability_scan_config)

        message = str(exc_info.value)
        assert "main_repo" in message
        assert "CapabilityRecord" in message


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
