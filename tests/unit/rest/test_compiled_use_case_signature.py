"""What REST compilation exposes from a use case's signature and query declaration."""

from __future__ import annotations

import inspect
from enum import StrEnum
from typing import TYPE_CHECKING, Any

import pytest

from loom.core.engine.errors import CompilationError
from loom.core.engine.signature import ExecuteParameter
from loom.core.model import BaseModel, ColumnField
from loom.core.model.struct import StrictStruct
from loom.core.stores.repository.query import PageResult, QuerySpec
from loom.core.use_case import Created, Query
from loom.core.use_case.use_case import UseCase
from loom.rest._selection import InterfaceCompilationError
from loom.testing import make
from tests.unit.rest.doubles import CompileRoute

if TYPE_CHECKING:
    from uuid import UUID


class Parcel(BaseModel):
    __tablename__ = "rest_signature_parcel"

    id: int = ColumnField(primary_key=True)
    weight: int = ColumnField()


class ParcelId(StrictStruct):
    id: int


class GetParcel(UseCase[Any, str]):
    async def execute(self, parcel_id: int, *args: str, **kwargs: str) -> str:
        raise NotImplementedError


class ListParcels(UseCase[Parcel, Any]):
    async def execute(self, query: QuerySpec) -> PageResult[Parcel] | PageResult[ParcelId]:
        raise NotImplementedError


class ListParcelIds(UseCase[Parcel, Any]):
    async def execute(self, query: QuerySpec) -> PageResult[ParcelId] | PageResult[Parcel]:
        raise NotImplementedError


class GetParcelByReference(UseCase[Any, str]):
    async def execute(self, reference: UUID, *, weight: int) -> str:
        raise NotImplementedError


class PutParcel(UseCase[Any, Any]):
    async def execute(self, parcel_id: int) -> int | str | Created[int]:
        raise NotImplementedError


class ParcelStatus(StrEnum):
    SHIPPED = "shipped"


class ParcelQuery(StrictStruct):
    status: ParcelStatus


class SearchParcels(UseCase[Any, str]):
    async def execute(self, query: ParcelQuery = Query()) -> str:
        raise NotImplementedError


class TestCompiledUseCaseSignature:
    def test_variadic_parameters_are_not_route_parameters(
        self, compile_route: CompileRoute
    ) -> None:
        route = compile_route(GetParcel)

        assert route.signature.parameters == (
            make(
                ExecuteParameter, name="parcel_id", annotation=int, default=inspect.Parameter.empty
            ),
        )

    @pytest.mark.parametrize(
        "use_case", [ListParcels, ListParcelIds], ids=["full-first", "id-first"]
    )
    def test_a_field_only_one_response_member_shows_cannot_sort(
        self, compile_route: CompileRoute, use_case: type[UseCase[Any, Any]]
    ) -> None:
        with pytest.raises(InterfaceCompilationError) as error:
            compile_route(use_case, sortable=("weight",))

        assert str(error.value) == (
            "Parcels: route (GET, '/'): "
            "sortable field 'weight' is not a field of the items the route answers with, "
            "so sorting by it would reveal its values; show it in the response, or declare "
            "sortable=ALL to open every column on purpose."
        )

    def test_an_unresolvable_annotation_is_refused_at_compile(
        self, compile_route: CompileRoute
    ) -> None:
        with pytest.raises(CompilationError) as error:
            compile_route(GetParcelByReference)

        assert (str(error.value), type(error.value.__cause__)) == (
            "GetParcelByReference.execute annotations cannot be resolved "
            "(name 'UUID' is not defined); import the names they use at runtime, "
            "not only under TYPE_CHECKING",
            NameError,
        )

    def test_a_created_result_keeps_every_other_member(self, compile_route: CompileRoute) -> None:
        route = compile_route(PutParcel)

        assert route.result_type == int | str

    def test_enum_query_field_keeps_its_schema_definition(
        self, compile_route: CompileRoute
    ) -> None:
        (field,) = compile_route(SearchParcels).query_fields

        assert field.schema == {
            "$ref": "#/$defs/ParcelStatus",
            "$defs": {"ParcelStatus": {"title": "ParcelStatus", "enum": ["shipped"]}},
        }
