"""Unit tests for loom.rest.autocrud."""

from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any, get_args, get_origin
from uuid import NAMESPACE_URL

import msgspec
import pytest

from loom.core.command import Command
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.errors import BoundaryValidationError, InvalidValue
from loom.core.model import BaseModel, BusinessKey, ColumnField, KeyHash, LoomStruct
from loom.core.model.enums import Cardinality, ServerDefault
from loom.core.model.relation import RelationField
from loom.core.use_case.constants import CrudOp
from loom.core.use_case.keys import get_use_case_key
from loom.core.use_case.use_case import UseCase
from loom.rest.autocrud import GeneratedCrud
from loom.rest.model import RestRoute
from loom.rest.parser import PydanticCommandParser
from loom.testing import InMemoryRepository
from tests.unit.rest.doubles import CompositeKeyed


class _IntItem(LoomStruct):
    id: int
    name: str


class _StrItem(LoomStruct):
    id: str
    name: str


class _NoIdItem(LoomStruct):
    name: str


class _RichModel(BaseModel):
    """Model with PK, server-default, FK column, and a Relation."""

    __tablename__ = "test_rich_model_autocrud"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=100)
    created_at: datetime | None = ColumnField(server_default=ServerDefault.NOW)
    customer_id: int = ColumnField(foreign_key="customers.id")
    customer: list[Any] = RelationField(
        foreign_key="customer_id",
        cardinality=Cardinality.MANY_TO_ONE,
    )


class _FactoryModel(BaseModel):
    __tablename__ = "test_factory_model_autocrud"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=100)
    tags: list[str] = []


class _CallerKeyModel(BaseModel):
    __tablename__ = "test_caller_key_autocrud"

    id: str = ColumnField(primary_key=True)
    code: str = ColumnField(server_default=ServerDefault.UUID4)
    created_at: datetime = ColumnField(server_default=ServerDefault.NOW)


class TestGeneratedRoutes:
    def test_default_routes_cover_all_operations(self) -> None:
        routes = GeneratedCrud(_IntItem).routes(())

        assert tuple(get_use_case_key(route.use_case) for route in routes) == (
            "__int_item:create",
            "__int_item:get",
            "__int_item:list",
            "__int_item:update",
            "__int_item:delete",
        )
        assert all(isinstance(route, RestRoute) for route in routes)

    def test_include_filters_ops(self) -> None:
        routes = GeneratedCrud(_IntItem).routes((CrudOp.CREATE, CrudOp.GET))

        assert tuple(route.method for route in routes) == ("POST", "GET")

    @pytest.mark.parametrize(
        ("operation", "path", "status"),
        [
            (CrudOp.CREATE, "/", 201),
            (CrudOp.GET, "/{id}", 200),
            (CrudOp.LIST, "/", 200),
            (CrudOp.UPDATE, "/{id}", 200),
            (CrudOp.DELETE, "/{id}", 200),
        ],
        ids=[op.value for op in CrudOp],
    )
    def test_route_contract(self, operation: CrudOp, path: str, status: int) -> None:
        (route,) = GeneratedCrud(_IntItem).routes((operation,))

        assert (route.path, route.status_code) == (path, status)

    @pytest.mark.parametrize(
        ("include", "public", "message"),
        [
            (
                (CrudOp.CREATE,),
                ("get",),
                "_IntItem: public names ['get'], which include does not generate; "
                "the generated operations are create",
            ),
            (
                (),
                ("fetch",),
                "_IntItem: public names ['fetch'], which include does not generate; "
                "the generated operations are create, get, list, update, delete",
            ),
        ],
        ids=["outside-include", "unknown"],
    )
    def test_public_naming_an_operation_not_generated_is_refused(
        self, include: tuple[str, ...], public: tuple[str, ...], message: str
    ) -> None:
        with pytest.raises(InvalidValue) as error:
            GeneratedCrud(_IntItem).routes(include, public)

        assert str(error.value) == message


class TestCompositeKeyRoutes:
    def test_default_routes_leave_out_the_by_id_operations(self) -> None:
        routes = GeneratedCrud(CompositeKeyed).routes(include=())

        assert {(route.method, route.path) for route in routes} == {("POST", "/"), ("GET", "/")}

    def test_requested_by_id_operation_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r"\(account_id, id\)"):
            GeneratedCrud(CompositeKeyed).routes(include=("list", "get"))


class TestGeneratedUseCases:
    def test_concurrent_cold_calls_publish_one_set_of_classes(
        self, concurrent_crud: tuple[Mapping[str, Any], Mapping[str, Any]]
    ) -> None:
        first, second = concurrent_crud

        assert all(first[key] is second[key] for key in first)

    def test_the_published_mapping_is_read_only(self) -> None:
        use_cases: Any = GeneratedCrud(_StrItem).use_cases()

        with pytest.raises(TypeError, match="does not support item assignment"):
            use_cases["get"] = use_cases["get"]

    def test_same_use_cases_are_returned_for_the_same_model(self) -> None:
        first = GeneratedCrud(_IntItem).use_cases()

        assert GeneratedCrud(_IntItem).use_cases() is first

    def test_different_models_get_different_classes(self) -> None:
        left = GeneratedCrud(_IntItem).use_cases()[CrudOp.CREATE]
        right = GeneratedCrud(_StrItem).use_cases()[CrudOp.CREATE]

        assert left is not right

    @pytest.mark.parametrize("role", ["create_input", "update_input"], ids=["create", "update"])
    def test_cache_contains_input_commands(self, role: str) -> None:
        assert issubclass(GeneratedCrud(_IntItem).use_cases()[role], Command)


class TestAutoCrudUseCaseCompilation:
    @pytest.mark.parametrize(
        ("operation", "input_name", "parameters"),
        [
            (CrudOp.CREATE, "cmd", ()),
            (CrudOp.GET, None, ("id", "profile")),
            (CrudOp.LIST, None, ("query", "profile")),
            (CrudOp.UPDATE, "cmd", ("id",)),
            (CrudOp.DELETE, None, ("id",)),
        ],
        ids=[op.value for op in CrudOp],
    )
    def test_generated_use_case_compiles(
        self, operation: CrudOp, input_name: str | None, parameters: tuple[str, ...]
    ) -> None:
        use_case = GeneratedCrud(_IntItem).use_cases()[operation]
        plan = UseCaseCompiler().compile(use_case)

        actual_input = plan.input_binding.name if plan.input_binding else None
        assert (actual_input, tuple(binding.name for binding in plan.param_bindings)) == (
            input_name,
            parameters,
        )

    def test_embeds_the_model_for_repository_binding(self) -> None:
        use_case = GeneratedCrud(_IntItem).use_cases()[CrudOp.CREATE]
        (base,) = (base for base in use_case.__orig_bases__ if get_origin(base) is UseCase)

        assert get_args(base)[0] is _IntItem

    @pytest.mark.parametrize("operation", tuple(CrudOp), ids=[op.value for op in CrudOp])
    def test_generated_use_case_has_a_typed_return(self, operation: CrudOp) -> None:
        use_case = GeneratedCrud(_IntItem).use_cases()[operation]

        assert use_case.execute.__annotations__.get("return") not in (None, Any)


class TestIdCoerce:
    @pytest.mark.parametrize(
        ("model", "value", "expected"),
        [(_IntItem, "42", 42), (_StrItem, "abc", "abc"), (_NoIdItem, "hello", "hello")],
        ids=["integer", "string", "no-id"],
    )
    def test_id_coercion(self, model: type, value: str, expected: int | str) -> None:
        result = GeneratedCrud(model)._id_coerce()(value)

        assert result == expected


@pytest.mark.parametrize(
    ("derive", "name", "names"),
    [
        (GeneratedCrud(_RichModel).create_input, "_RichModelCreateInput", ("name", "customer_id")),
        (
            GeneratedCrud(_RichModel).update_input,
            "_RichModelUpdateInput",
            ("name", "customer_id"),
        ),
    ],
    ids=["create", "update"],
)
class TestGeneratedWriteCommands:
    def test_only_writable_columns_appear(
        self, derive: Callable[[], type[Command]], name: str, names: tuple[str, ...]
    ) -> None:
        assert tuple(field.name for field in msgspec.structs.fields(derive())) == names

    def test_name(
        self, derive: Callable[[], type[Command]], name: str, names: tuple[str, ...]
    ) -> None:
        assert derive().__name__ == name

    def test_is_a_command(
        self, derive: Callable[[], type[Command]], name: str, names: tuple[str, ...]
    ) -> None:
        assert issubclass(derive(), Command)


class TestWriteInputs:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("payload", "expected"),
        [
            ({"id": "caller", "code": "override"}, "override"),
            ({"id": "caller"}, msgspec.UNSET),
        ],
        ids=["overridden", "omitted"],
    )
    async def test_generated_create_accepts_caller_key(
        self, payload: dict[str, str], expected: Any
    ) -> None:
        command, _ = PydanticCommandParser().parse(
            GeneratedCrud(_CallerKeyModel).create_input(), payload
        )
        assert command.code == expected
        result = await InMemoryRepository(_CallerKeyModel).create(command)

        assert result.id == "caller"

    @pytest.mark.asyncio
    async def test_write_response_translates_invalid_value(self) -> None:
        async def rejected() -> None:
            raise InvalidValue("invalid quantity")

        with pytest.raises(BoundaryValidationError, match="invalid quantity"):
            await GeneratedCrud._write_response(rejected())

    @pytest.mark.asyncio
    async def test_create_accepts_a_required_update_only_stamp(self) -> None:
        class AuditedRecord(BaseModel):
            id: int = ColumnField(primary_key=True)
            modified: datetime = ColumnField(server_onupdate="now")

        command, _ = PydanticCommandParser().parse(
            GeneratedCrud(AuditedRecord).create_input(),
            {"id": 1, "modified": "2000-01-01T00:00:00Z"},
        )
        created = await InMemoryRepository(AuditedRecord).create(command)

        assert created.modified.isoformat() == "2000-01-01T00:00:00+00:00"

    def test_patch_excludes_update_only_filled_fields(self) -> None:
        class AuditedRecord(BaseModel):
            id: int = ColumnField(primary_key=True)
            label: str
            modified: datetime = ColumnField(server_onupdate="now")

        fields = msgspec.structs.fields(GeneratedCrud(AuditedRecord).update_input())
        assert tuple(field.name for field in fields) == ("label",)

    def test_plain_struct_fields_are_all_writable(self) -> None:
        command = GeneratedCrud(_IntItem).create_input()

        assert tuple(field.name for field in msgspec.structs.fields(command)) == ("id", "name")

    def test_create_keeps_default_factories(self) -> None:
        command = GeneratedCrud(_FactoryModel).create_input()

        assert command(name="a").tags == []

    def test_patch_fields_accept_unset_by_default(self) -> None:
        fields = msgspec.structs.fields(GeneratedCrud(_RichModel).update_input())

        assert all(
            field.default is msgspec.UNSET and msgspec.UnsetType in get_args(field.type)
            for field in fields
        )


class _CodedModel(BaseModel):
    __tablename__ = "test_coded_model_autocrud"
    __business_key__ = BusinessKey("portal")

    id: str = ColumnField(primary_key=True, derived=KeyHash.sha256())
    code: str = ColumnField(derived=KeyHash.uuid5(NAMESPACE_URL))
    portal: str = ColumnField()


class TestDerivedFieldsInWriteInputs:
    @pytest.mark.parametrize(
        ("derive", "expected"),
        [
            (GeneratedCrud(_CodedModel).create_input, {"portal"}),
            (GeneratedCrud(_CodedModel).update_input, set()),
        ],
        ids=["create", "update"],
    )
    def test_a_field_derived_beside_the_id_is_left_out(
        self, derive: Any, expected: set[str]
    ) -> None:
        field_names = {f.name for f in msgspec.structs.fields(derive())}

        assert field_names == expected
