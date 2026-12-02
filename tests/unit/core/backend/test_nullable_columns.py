"""A column's nullability follows its field's annotation unless ``nullable=`` is declared."""

from __future__ import annotations

from enum import Enum
from typing import Annotated, Literal

import msgspec
import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects.postgresql.base import PGDialect
from sqlalchemy.dialects.sqlite.base import SQLiteDialect
from sqlalchemy.engine import Dialect
from sqlalchemy.schema import CreateTable

from loom.core.model import (
    BaseModel,
    ColumnFieldSpec,
    Field,
    Integer,
    LoomStruct,
    ModelDeclaration,
    String,
)
from loom.core.model.types import SmallInteger, TinyInteger
from loom.stores.sqlalchemy.schema import compile_all
from loom.testing import make


class Reading(BaseModel):
    __tablename__ = "nullable_readings"

    required: int
    id: int | None = ColumnFieldSpec.column(primary_key=True, autoincrement=True, default=None)
    optional: int | None = None
    annotated_optional: Annotated[int | None, Field()] = None
    declared_not_null: int | None = ColumnFieldSpec.column(nullable=False, default=None)
    declared_null: int = ColumnFieldSpec.column(Integer, nullable=True)
    tiny: Annotated[int, TinyInteger]
    small: Annotated[int, SmallInteger]


class _Tone(Enum):
    LOW = "low"
    HIGH = "high"


class _Detail(LoomStruct):
    note: str


class Shapes(BaseModel):
    __tablename__ = "nullable_shapes"

    id: int = ColumnFieldSpec.column(primary_key=True)
    annotated_then_optional: Annotated[int, Field()] | None = None
    unset_only: int | msgspec.UnsetType = msgspec.UNSET
    enum_optional: _Tone | None = ColumnFieldSpec.column(String(8), default=None)
    struct_optional: _Detail | None = None
    literal_none: Literal[None] = ColumnFieldSpec.column(String(8), default=None)
    literal_with_none: Literal["a", None] = ColumnFieldSpec.column(String(8), default=None)
    literal_without_none: Literal["a", "b"] = ColumnFieldSpec.column(String(8), default="a")


class TestNullableAnnotationShape:
    @pytest.mark.parametrize(
        ("name", "nullable"),
        [
            ("annotated_then_optional", True),
            ("unset_only", False),
            ("enum_optional", True),
            ("struct_optional", True),
            ("literal_none", True),
            ("literal_with_none", True),
            ("literal_without_none", False),
        ],
    )
    def test_the_annotation_shape_decides_the_nullability(self, name: str, nullable: bool) -> None:
        assert make(ModelDeclaration, model=Shapes).column_fields()[name].field.nullable is nullable


def _ddl(dialect: Dialect) -> str:
    metadata = MetaData()
    compile_all(Reading, metadata=metadata)
    return str(CreateTable(metadata.tables["nullable_readings"]).compile(dialect=dialect))


_BIG_INTEGER_DDL = [(PGDialect(), "BIGINT"), (SQLiteDialect(), "INTEGER")]


class TestOptionalNullColumns:
    @pytest.mark.parametrize(("dialect", "big"), _BIG_INTEGER_DDL)
    def test_an_optional_field_gives_a_null_column(self, dialect: Dialect, big: str) -> None:
        ddl = _ddl(dialect)

        assert f"\toptional {big}," in ddl
        assert f"\tannotated_optional {big}," in ddl

    @pytest.mark.parametrize(("dialect", "big"), _BIG_INTEGER_DDL)
    def test_a_field_that_does_not_admit_none_gives_a_not_null_column(
        self, dialect: Dialect, big: str
    ) -> None:
        assert f"\trequired {big} NOT NULL" in _ddl(dialect)

    @pytest.mark.parametrize(("dialect", "big"), _BIG_INTEGER_DDL)
    def test_a_declared_nullable_wins_over_the_annotation(self, dialect: Dialect, big: str) -> None:
        ddl = _ddl(dialect)

        assert f"\tdeclared_not_null {big} NOT NULL" in ddl
        assert "\tdeclared_null INTEGER," in ddl

    @pytest.mark.parametrize("dialect", [PGDialect(), SQLiteDialect()])
    @pytest.mark.parametrize("column", ["tiny", "small"])
    def test_the_small_integers_are_a_smallint(self, dialect: Dialect, column: str) -> None:
        assert f"\t{column} SMALLINT NOT NULL" in _ddl(dialect)

    def test_an_optional_primary_key_stays_not_null(self) -> None:
        metadata = MetaData()
        compile_all(Reading, metadata=metadata)

        assert metadata.tables["nullable_readings"].c.id.nullable is False
        assert "\tid BIGSERIAL NOT NULL" in _ddl(PGDialect())

    def test_the_resolved_field_carries_the_nullability(self) -> None:
        fields = make(ModelDeclaration, model=Reading).column_fields()

        assert {name: info.field.nullable for name, info in fields.items()} == {
            "required": False,
            "id": False,
            "optional": True,
            "annotated_optional": True,
            "declared_not_null": False,
            "declared_null": True,
            "tiny": False,
            "small": False,
        }
