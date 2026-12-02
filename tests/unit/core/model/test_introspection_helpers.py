"""Unit tests for the shared annotation helpers in ``model.introspection``."""

from __future__ import annotations

import typing
from dataclasses import replace
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum, IntEnum, IntFlag, StrEnum
from typing import Annotated, Any, Generic, Literal, TypeVar
from uuid import UUID

import msgspec
import pytest

from loom.core.model import (
    JSON,
    BaseModel,
    Cardinality,
    ColumnFieldSpec,
    Field,
    Postgres,
    RelationField,
)
from loom.core.model.inference import AnnotatedClass, Annotation
from loom.core.model.introspection import ModelDeclaration
from loom.core.model.types import (
    BigInteger,
    Bytes,
    ColumnType,
    Date,
    DateTime,
    Float,
    Integer,
    String,
    Time,
    Uuid,
)
from loom.testing import make
from tests.unit.core.doubles import AcmeNote


class AcmeHintParent:
    note: AcmeNote
    notes: list[AcmeNote] | msgspec.UnsetType
    tagged: Annotated[int, "unit"]


class _Unresolvable:
    """A class whose annotation never resolves to a real name."""


# Assigned after the fact: a quoted annotation in the class body would be
# reported as an undefined name by the type checker, and the point of this
# fixture is precisely that the name does not exist at runtime.
_Unresolvable.__annotations__ = {"later": "_NeverDefined"}


_T = TypeVar("_T")


class _Box(Generic[_T]):
    pass


class _OtherBox(Generic[_T]):
    pass


class TestResolveTypeHints:
    def test_resolves_annotations_of_a_plain_class(self) -> None:
        hints = make(AnnotatedClass, target=AcmeHintParent).type_hints()

        assert hints["note"] is AcmeNote

    def test_returns_empty_mapping_for_unresolvable_forward_reference(self) -> None:
        assert make(AnnotatedClass, target=_Unresolvable).type_hints() == {}

    def test_include_extras_keeps_annotated_metadata(self) -> None:
        hints = make(AnnotatedClass, target=AcmeHintParent).type_hints(include_extras=True)

        assert getattr(hints["tagged"], "__metadata__", ()) == ("unit",)

    def test_without_include_extras_strips_annotated_metadata(self) -> None:
        hints = make(AnnotatedClass, target=AcmeHintParent).type_hints()

        assert hints["tagged"] is int


class TestUnionInnerArgs:
    @pytest.mark.parametrize(
        ("hint", "expected"),
        [
            (int | None, (int,)),
            (AcmeNote | msgspec.UnsetType, (AcmeNote,)),
            (typing.Union[int, str], (int, str)),  # noqa: UP007
            (list[int], None),
        ],
        ids=["none", "unset", "typing-union", "non-union"],
    )
    def test_removes_absent_members(self, hint: Any, expected: tuple[type, ...] | None) -> None:
        assert make(Annotation, hint=hint).inner_args == expected


class TestModelType:
    def test_unwraps_a_list_inside_a_union(self) -> None:
        hints = make(AnnotatedClass, target=AcmeHintParent).type_hints()

        assert make(Annotation, hint=hints["notes"]).model_type() is AcmeNote

    @pytest.mark.parametrize(
        ("hint", "expected"),
        [(AcmeNote, AcmeNote), (list[dict[str, Any]], None), (None, None)],
        ids=["bare-class", "parameterised-dict", "non-type"],
    )
    def test_finds_the_wrapped_model(self, hint: Any, expected: type | None) -> None:
        assert make(Annotation, hint=hint).model_type() is expected


class TestListElementType:
    @pytest.mark.parametrize(
        ("hint", "expected"),
        [
            (list[AcmeNote], AcmeNote),
            (list[AcmeNote] | msgspec.UnsetType, AcmeNote),
            (AcmeNote, None),
            (list[dict[str, Any]], None),
        ],
        ids=["list", "list-or-unset", "bare-class", "non-class-element"],
    )
    def test_requires_a_list_with_a_concrete_element(
        self, hint: Any, expected: type | None
    ) -> None:
        assert make(Annotation, hint=hint).list_element_type() is expected


class TestGenericTypeArg:
    @pytest.mark.parametrize(
        ("hint", "expected"),
        [
            (_Box[AcmeNote], AcmeNote),
            (_OtherBox[AcmeNote], None),
            (AcmeNote, None),
            (_Box[list[int]], None),
        ],
        ids=["matching-origin", "different-origin", "non-generic", "non-class-argument"],
    )
    def test_requires_the_matching_origin_and_a_class(
        self, hint: Any, expected: type | None
    ) -> None:
        assert make(Annotation, hint=hint).generic_type_arg(_Box) is expected


class _Optionals(msgspec.Struct):
    count: int | None = None
    label: str | None = None


class TestOptionalColumnTypes:
    def test_maps_a_pep604_optional_to_its_inner_column_type(self) -> None:
        assert (
            make(ModelDeclaration, model=_Optionals).column_fields()["count"].column_type
            == BigInteger
        )

    def test_maps_a_typing_optional_to_its_inner_column_type(self) -> None:
        assert (
            make(ModelDeclaration, model=_Optionals).column_fields()["label"].column_type
            == String()
        )


class _Unsettable(BaseModel):
    __tablename__ = "introspection_unsettable"

    id: int = ColumnFieldSpec.column(primary_key=True)
    label: str | msgspec.UnsetType = msgspec.UNSET
    count: int | msgspec.UnsetType = msgspec.UNSET
    note: str | None | msgspec.UnsetType = msgspec.UNSET
    code: Annotated[str, String(20)] | msgspec.UnsetType = msgspec.UNSET


class TestUnsetColumnTypes:
    @pytest.mark.parametrize(
        ("name", "column_type"),
        [("label", String()), ("count", BigInteger), ("note", String()), ("code", String(20))],
    )
    def test_unset_type_does_not_change_the_inferred_column_type(
        self, name: str, column_type: ColumnType
    ) -> None:
        assert (
            make(ModelDeclaration, model=_Unsettable).column_fields()[name].column_type
            == column_type
        )

    @pytest.mark.parametrize(("name", "nullable"), [("label", False), ("note", True)])
    def test_only_none_makes_an_unset_field_nullable(self, name: str, nullable: bool) -> None:
        assert (
            make(ModelDeclaration, model=_Unsettable).column_fields()[name].field.nullable
            is nullable
        )

    def test_an_unset_scalar_field_is_a_scalar_column(self) -> None:
        assert set(make(ModelDeclaration, model=_Unsettable).scalar_column_annotations()) == {
            "id",
            "label",
            "count",
            "note",
            "code",
        }


class _Temporal(msgspec.Struct):
    day: date
    at: time | None = None


class TestTemporalColumnTypes:
    def test_infers_date_and_time_columns_for_date_and_time_annotations(self) -> None:
        fields = make(ModelDeclaration, model=_Temporal).column_fields()

        assert (fields["day"].column_type, fields["at"].column_type) == (Date, Time)


class _Keyed(BaseModel):
    __tablename__ = "introspection_keyed"

    id: int = ColumnFieldSpec.column(primary_key=True)
    ref: UUID
    alt: UUID | None = None


class TestUuidColumnTypes:
    def test_infers_a_uuid_column_for_a_uuid_annotation_optional_or_not(self) -> None:
        fields = make(ModelDeclaration, model=_Keyed).column_fields()

        assert (fields["ref"].column_type, fields["alt"].column_type) == (Uuid, Uuid)

    def test_a_uuid_column_is_scalar(self) -> None:
        assert make(ModelDeclaration, model=_Keyed).scalar_column_annotations() == {
            "id": int,
            "ref": UUID,
            "alt": UUID | None,
        }


class _Status(StrEnum):
    PAID = "paid"


class _Priority(IntEnum):
    HIGH = 1


class _Colour(Enum):
    RED = "red"


class _Mask(IntFlag):
    READ = 1


class _Ratio(float, Enum):
    HALF = 0.5


class _Amount(Decimal, Enum):
    ONE = Decimal("1")


class _Day(date, Enum):
    FIRST = (2026, 1, 1)


class _Moment(datetime, Enum):
    EPOCH = (2026, 1, 1, 0, 0)


class _Hour(time, Enum):
    NOON = (12, 0)


class _Tag(bytes, Enum):
    RAW = b"raw"


class _Enums(BaseModel):
    __tablename__ = "enums"
    status: _Status
    sized: _Status = ColumnFieldSpec.column(length=12)
    maybe: _Status | None = None
    priority: _Priority = _Priority.HIGH
    colour: _Colour = ColumnFieldSpec.column(String(8), default=_Colour.RED)
    mode: Annotated[Literal["a", "b"], String(1)] = "a"
    maybe_mode: Annotated[Literal["a", "b"], String(1)] | None = None
    annotated_maybe: Annotated[_Status | None, Field(length=12)] = None
    declared_mode: Annotated[Literal["a", "b"], String(1)] | None = ColumnFieldSpec.column(
        nullable=True
    )


class _MixedEnums(BaseModel):
    __tablename__ = "mixed_enums"
    status: _Status
    priority: _Priority
    mask: _Mask
    ratio: _Ratio
    amount: _Amount
    day: _Day
    moment: _Moment
    hour: _Hour
    tag: _Tag


class _AnnotatedFields(BaseModel):
    __tablename__ = "annotated_fields"
    key: Annotated[int, Field(primary_key=True)]
    count: Annotated[int | None, msgspec.Meta(ge=0)] = None
    note: Annotated[str | None, Field(nullable=True)] = None


class _PlainEnum(BaseModel):
    __tablename__ = "plain_enums"
    colour: _Colour


class _Literal(BaseModel):
    __tablename__ = "literals"
    mode: Literal["a", "b"] | None = ColumnFieldSpec.column(nullable=True)


class _AnnotatedLiteral(BaseModel):
    __tablename__ = "annotated_literals"
    mode: Annotated[Literal["a", "b"], "a note"] = "a"


class TestEnumColumnTypes:
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("status", String()),
            ("sized", String(12)),
            ("maybe", String()),
            ("priority", BigInteger),
            ("colour", String(8)),
            ("mode", String(1)),
            ("maybe_mode", String(1)),
            ("annotated_maybe", String(12)),
        ],
        ids=["str", "length", "optional", "int", "declared-type", "literal", "inner", "outer"],
    )
    def test_infers_the_scalar_type_with_declared_metadata(
        self, name: str, expected: ColumnType
    ) -> None:
        assert make(ModelDeclaration, model=_Enums).column_fields()[name].column_type == expected

    def test_a_column_field_without_a_type_takes_the_annotated_column_type(self) -> None:
        info = make(ModelDeclaration, model=_Enums).column_fields()["declared_mode"]

        assert (info.column_type, info.field.nullable) == (String(1), True)

    @pytest.mark.parametrize(
        ("field", "expected"),
        [
            ("status", String()),
            ("priority", BigInteger),
            ("mask", BigInteger),
            ("ratio", Float),
            ("day", Date),
            ("moment", DateTime(tz=True)),
            ("hour", Time),
            ("tag", Bytes),
        ],
    )
    def test_an_enum_follows_the_scalar_type_it_is_mixed_with(
        self, field: str, expected: ColumnType
    ) -> None:
        info = make(ModelDeclaration, model=_MixedEnums).column_fields()[field]

        assert (info.column_type, info.resolved.is_undeclared) == (expected, False)

    @pytest.mark.parametrize(
        ("model", "field"),
        [(_PlainEnum, "colour"), (_Literal, "mode"), (_AnnotatedLiteral, "mode")],
    )
    def test_a_plain_enum_or_literal_without_a_column_type_needs_one_declared(
        self, model: type, field: str
    ) -> None:
        info = make(ModelDeclaration, model=model).column_fields()[field]

        assert (info.column_type, info.resolved.is_undeclared) == (None, True)

    def test_a_decimal_enum_without_a_column_type_needs_one_declared(self) -> None:
        info = make(ModelDeclaration, model=_MixedEnums).column_fields()["amount"]

        assert (info.column_type, info.resolved.is_undeclared) == (None, True)

    def test_declared_and_inferable_fields_need_no_declared_type(self) -> None:
        assert not any(
            info.resolved.is_undeclared
            for info in make(ModelDeclaration, model=_Enums).column_fields().values()
        )


class TestAnnotatedColumnFields:
    def test_a_field_in_annotated_without_a_column_type_takes_effect(self) -> None:
        fields = make(ModelDeclaration, model=_AnnotatedFields).column_fields()

        assert (fields["key"].field.primary_key, fields["key"].column_type) == (True, BigInteger)
        assert (fields["note"].field.nullable, fields["note"].column_type) == (True, String())

    def test_an_optional_inside_annotated_follows_its_scalar_type(self) -> None:
        assert (
            make(ModelDeclaration, model=_AnnotatedFields).column_fields()["count"].column_type
            == BigInteger
        )


class _Shelf(BaseModel):
    __tablename__ = "introspection_shelves"

    id: int = ColumnFieldSpec.column(primary_key=True)
    label: str = ColumnFieldSpec.column(length=2)
    tags: list[str] = ColumnFieldSpec.column()
    words: str = ColumnFieldSpec.column(Postgres.TSVECTOR)
    marks: list[int] = ColumnFieldSpec.column(Postgres.ARRAY(Integer))


class AcmeIntrospectionBook(BaseModel):
    __tablename__ = "introspection_books"

    id: int = ColumnFieldSpec.column(primary_key=True)
    rank: Annotated[int, msgspec.Meta(ge=1)] | None = ColumnFieldSpec.column()
    settings: dict[str, Any] = ColumnFieldSpec.column(JSON)
    shelf_id: int = ColumnFieldSpec.column(foreign_key="introspection_shelves.id")
    shelf: _Shelf | None = RelationField(
        foreign_key="shelf_id", cardinality=Cardinality.MANY_TO_ONE
    )


class _Priced(BaseModel):
    __tablename__ = "introspection_priced"

    price: Decimal
    maybe: Decimal | None = None


class TestColumnFieldInfo:
    def test_where_derived_was_declared_takes_no_part_in_equality_hash_or_repr(self) -> None:
        info = make(ModelDeclaration, model=_Shelf).column_fields()["label"]
        declared_in_annotation = replace(info, derives_in_annotation=True)

        assert (len({info, declared_in_annotation}), repr(declared_in_annotation)) == (
            1,
            repr(info),
        )


class TestScalarColumnAnnotations:
    def test_scalar_columns_map_to_their_annotation_without_metadata(self) -> None:
        assert make(ModelDeclaration, model=AcmeIntrospectionBook).scalar_column_annotations() == {
            "id": int,
            "rank": int | None,
            "shelf_id": int,
        }

    def test_json_array_and_text_search_columns_are_not_scalar(self) -> None:
        assert set(make(ModelDeclaration, model=_Shelf).scalar_column_annotations()) == {
            "id",
            "label",
        }

    def test_a_decimal_without_a_column_type_is_not_listed(self) -> None:
        assert make(ModelDeclaration, model=_Priced).scalar_column_annotations() == {}
