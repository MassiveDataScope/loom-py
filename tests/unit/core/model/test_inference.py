"""Unit tests for column type inference in ``model.inference``."""

from __future__ import annotations

import gc
import weakref
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from enum import Enum
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    Final,
    Literal,
    NotRequired,
    Required,
    TypedDict,
    Union,
)

import msgspec
import pytest
from typing_extensions import ReadOnly

from loom.core.model.field import ColumnFieldSpec
from loom.core.model.inference import (
    AnnotatedClass,
    Annotation,
    ListShape,
    Opaque,
    ResolvedField,
)
from loom.core.model.types import JSON, BigInteger, ColumnType, Float, JsonStr, Numeric, String

if TYPE_CHECKING:
    from fractions import Fraction as NotImported


class _Tone(Enum):
    LOW = "low"


class _Money:
    pass


class _Foreign:
    value: NotImported


class _HoldsForeign(msgspec.Struct):
    item: _Foreign


@dataclass
class _Parcel:
    weight: float
    label: str | None = None


class _Tree(msgspec.Struct):
    label: str
    children: list[_Tree]


class _Scalars(msgspec.Struct):
    amount: Decimal
    span: timedelta
    tone: _Tone
    mode: Literal["a", "b"]
    anything: Any
    mixed: int | str
    money: _Money
    payload: JsonStr


class _Address(TypedDict, total=False):
    street: Required[str]
    zip: NotRequired[str]
    floor: ReadOnly[int]
    unit: Required[Annotated[int, Float]]
    note: Required[str | None]


class _Letter(msgspec.Struct):
    count: Final[int]
    address: _Address


def _fields(cls: type) -> dict[str, ResolvedField]:
    return {field.name: field for field in AnnotatedClass(cls).resolve()}


_UNDECLARED_REASONS = {
    "amount": "a Decimal",
    "span": "a timedelta",
    "tone": "a plain Enum",
    "mode": "a Literal",
    "anything": "Any",
    "mixed": "a union of types that are not all JSON",
    "money": "_Money, a class that is not a record",
}


class TestColumnTypes:
    @pytest.mark.parametrize(("name", "reason"), _UNDECLARED_REASONS.items())
    def test_a_field_with_no_rule_is_undeclared_with_its_reason(
        self, name: str, reason: str
    ) -> None:
        field = _fields(_Scalars)[name]

        assert (field.column_type, field.reason) == (None, reason)

    def test_an_annotation_that_is_not_a_class_is_undeclared(self) -> None:
        assert AnnotatedClass(list[int]).column_type.reason == "the annotation list[int]"

    def test_an_unhashable_annotation_is_undeclared(self) -> None:
        assert Annotation(([1],)).resolved.reason == "the annotation ([1],)"

    def test_a_union_of_json_members_infers_json(self) -> None:
        assert Annotation(dict | list).resolved.column_type == JSON

    @pytest.mark.parametrize(
        ("record", "name", "column_type"),
        [
            pytest.param(_Letter, "count", BigInteger, id="final"),
            pytest.param(_Address, "street", String(), id="required"),
            pytest.param(_Address, "zip", String(), id="not-required"),
            pytest.param(_Address, "floor", BigInteger, id="read-only"),
            pytest.param(_Address, "unit", Float, id="required-declared"),
        ],
    )
    def test_a_qualified_field_infers_the_type_it_qualifies(
        self, record: type, name: str, column_type: ColumnType
    ) -> None:
        assert _fields(record)[name].column_type == column_type

    def test_a_required_optional_member_is_nullable(self) -> None:
        assert _fields(_Address)["note"].nullable

    @pytest.mark.parametrize(
        ("hint", "origin_type"),
        [
            pytest.param(Final[int | None], int, id="qualifier-outside-optional"),
            pytest.param(Annotated[Final[str], String()], str, id="qualifier-inside-annotated"),
            pytest.param(
                Required[Annotated[int | None, Float]], int, id="annotated-inside-qualifier"
            ),
            pytest.param(list[int], list, id="generic"),
            pytest.param(int | str, object, id="union"),
        ],
    )
    def test_an_annotation_stands_for_the_class_inside_its_layers(
        self, hint: object, origin_type: type
    ) -> None:
        assert Annotation(hint).origin_type is origin_type

    def test_a_column_field_type_wins_over_the_annotation(self) -> None:
        class Reading(msgspec.Struct):
            value: Annotated[float, Float]

        declared = {"value": ColumnFieldSpec(Numeric(precision=9, scale=3))}

        (value,) = AnnotatedClass(Reading).resolve(declared)

        assert value.column_type == Numeric(precision=9, scale=3)

    def test_a_foreign_class_whose_hints_cannot_resolve_is_undeclared(self) -> None:
        (item,) = AnnotatedClass(_HoldsForeign).resolve()

        assert (item.column_type, item.reason) == (
            None,
            "_Foreign, a class whose annotations could not be resolved",
        )


class TestAnnotationUnions:
    @pytest.mark.parametrize(
        ("hint", "member", "admitted"),
        [
            pytest.param(str, str, True, id="itself"),
            pytest.param(str | None, str, True, id="union-member"),
            pytest.param(Union[str, None], type(None), True, id="typing-union"),  # noqa: UP007
            pytest.param(Annotated[str | None, Float], str, True, id="annotated"),
            pytest.param(Required[Annotated[int, Float]], int, True, id="qualifier"),
            pytest.param(Literal["a", None], type(None), True, id="literal-none"),
            pytest.param(Literal["a"], type(None), False, id="literal-without-none"),
            pytest.param(list[str | None], str, False, id="inside-generic"),
        ],
    )
    def test_an_annotation_admits_itself_or_a_member_of_its_union(
        self, hint: object, member: type, admitted: bool
    ) -> None:
        assert Annotation(hint).admits(member) is admitted

    @pytest.mark.parametrize(
        ("hint", "left"),
        [
            pytest.param(msgspec.UnsetType, Any, id="alone"),
            pytest.param(int, int, id="not-a-union"),
            pytest.param(int | msgspec.UnsetType, int, id="one-left"),
            pytest.param(Union[int, str, msgspec.UnsetType], int | str, id="several-left"),  # noqa: UP007
        ],
    )
    def test_dropping_a_member_leaves_the_rest_of_the_union(
        self, hint: object, left: object
    ) -> None:
        assert Annotation(hint).without(msgspec.UnsetType) == left

    @pytest.mark.parametrize(
        ("hint", "found"),
        [
            pytest.param(int, True, id="itself"),
            pytest.param(dict[str, list[int]], True, id="deep-argument"),
            pytest.param(dict[str, list[str]], False, id="absent"),
        ],
    )
    def test_an_annotation_mentions_a_type_at_any_depth(self, hint: object, found: bool) -> None:
        assert Annotation(hint).mentions(lambda candidate: candidate is int) is found


class TestFieldReaders:
    def test_a_struct_keeps_its_encode_names(self) -> None:
        class Customer(msgspec.Struct, rename="camel"):
            given_name: str

        (field,) = AnnotatedClass(Customer).resolve()

        assert (field.name, field.encode_name) == ("given_name", "givenName")

    def test_a_dataclass_encodes_as_its_field_names(self) -> None:
        names = [(f.name, f.encode_name) for f in AnnotatedClass(_Parcel).resolve()]

        assert names == [("weight", "weight"), ("label", "label")]

    def test_a_plain_class_leaves_its_class_vars_out(self) -> None:
        class Plain:
            code: str
            registry: ClassVar[dict[str, str]]

        names = [(f.name, f.encode_name) for f in AnnotatedClass(Plain).resolve()]

        assert names == [("code", "code")]

    def test_the_fields_of_a_class_built_at_run_time_are_collected_with_it(self) -> None:
        built = msgspec.defstruct("Built", [("code", str)])
        alive = weakref.ref(built)

        _ = AnnotatedClass(built).fields
        del built
        gc.collect()

        assert alive() is None

    def test_a_class_whose_metaclass_refuses_attributes_still_resolves(self) -> None:
        class Frozen(type):
            def __setattr__(cls, name: str, value: object) -> None:
                raise TypeError("class attributes are frozen")

        class Sealed(metaclass=Frozen):
            code: str

        (field,) = AnnotatedClass(Sealed).resolve()

        assert (field.name, field.column_type) == ("code", String())

    def test_a_class_met_again_becomes_opaque(self) -> None:
        (_, children) = AnnotatedClass(_Tree).resolve()

        assert isinstance(children.shape, ListShape)
        assert children.shape.item.shape == Opaque()
