"""A column's nullability follows its field's annotation unless ``nullable=`` is declared."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Annotated, Literal

import msgspec
import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects.postgresql.base import PGDialect
from sqlalchemy.dialects.sqlite.base import SQLiteDialect
from sqlalchemy.engine import Dialect
from sqlalchemy.schema import CreateTable

from loom.core.errors import InvalidType
from loom.core.model import (
    BaseModel,
    ColumnField,
    Field,
    Integer,
    KeyHash,
    LoomStruct,
    ModelDeclaration,
    ServerDefault,
    String,
)
from loom.core.model.types import SmallInteger, TinyInteger
from loom.stores.sqlalchemy.schema import compile_all
from loom.testing import make


class Reading(BaseModel):
    __tablename__ = "nullable_readings"

    required: int
    id: int | None = ColumnField(primary_key=True, autoincrement=True)
    optional: int | None = None
    annotated_optional: Annotated[int | None, Field()] = None
    declared_not_null: int = ColumnField(nullable=False)
    declared_null: int | None = ColumnField(Integer, nullable=True)
    tiny: Annotated[int, TinyInteger]
    small: Annotated[int, SmallInteger]


class _Tone(Enum):
    LOW = "low"
    HIGH = "high"


class _Detail(LoomStruct):
    note: str


class Shapes(BaseModel):
    __tablename__ = "nullable_shapes"

    id: int = ColumnField(primary_key=True)
    annotated_then_optional: Annotated[int, Field()] | None = None
    unset_only: int | msgspec.UnsetType = msgspec.UNSET
    enum_optional: _Tone | None = ColumnField(String(8), default=None)
    struct_optional: _Detail | None = None
    literal_none: Literal[None] = ColumnField(String(8), default=None)
    literal_with_none: Literal["a", None] = ColumnField(String(8), default=None)
    literal_without_none: Literal["a", "b"] = ColumnField(String(8), default="a")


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
        assert make(ModelDeclaration, model=Shapes).column_fields[name].field.nullable is nullable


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
    def test_a_declared_nullable_matches_the_annotation(self, dialect: Dialect, big: str) -> None:
        ddl = _ddl(dialect)

        assert f"\tdeclared_not_null {big} NOT NULL" in ddl
        assert "\tdeclared_null INTEGER," in ddl

    @pytest.mark.parametrize("dialect", [PGDialect(), SQLiteDialect()])
    @pytest.mark.parametrize("column", ["tiny", "small"])
    def test_the_small_integers_are_a_smallint(self, dialect: Dialect, column: str) -> None:
        assert f"\t{column} SMALLINT NOT NULL" in _ddl(dialect)

    def test_G2d_manual_integer_key_has_no_autoincrement(self) -> None:
        metadata = MetaData()
        compile_all(Shapes, metadata=metadata)

        assert metadata.tables["nullable_shapes"].c.id.autoincrement is False

    def test_an_optional_primary_key_stays_not_null(self) -> None:
        metadata = MetaData()
        compile_all(Reading, metadata=metadata)

        assert metadata.tables["nullable_readings"].c.id.nullable is False
        assert "\tid BIGSERIAL NOT NULL" in _ddl(PGDialect())

    def test_the_resolved_field_carries_the_nullability(self) -> None:
        fields = make(ModelDeclaration, model=Reading).column_fields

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


class TestColumnDeclarations:
    @pytest.mark.parametrize(
        ("annotation", "column", "message", "other_key"),
        [
            pytest.param(int, ColumnField(nullable=True), "nullable contradicts", False, id="A10"),
            pytest.param(
                int | None,
                ColumnField(primary_key=True, nullable=True),
                "primary key cannot be nullable",
                False,
                id="nullable-key",
            ),
            pytest.param(
                int,
                ColumnField(autoincrement=True),
                "autoincrement requires a primary key",
                False,
                id="autoincrement-without-key",
            ),
            pytest.param(
                int,
                ColumnField(primary_key=True, server_default=ServerDefault.OBJECT_ID),
                "OBJECT_ID requires a str primary key",
                False,
                id="object-id-type",
            ),
            pytest.param(
                str,
                ColumnField(primary_key=True, server_default=ServerDefault.OBJECT_ID),
                "OBJECT_ID requires a str primary key",
                True,
                id="object-id-composite",
            ),
            pytest.param(
                str,
                ColumnField(server_default=ServerDefault.OBJECT_ID),
                "OBJECT_ID requires a str primary key",
                False,
                id="object-id-non-key",
            ),
            pytest.param(
                int,
                ColumnField(server_onupdate="NOW"),
                "NOW requires date, time or datetime",
                False,
                id="now-update-type",
            ),
            pytest.param(
                int,
                ColumnField(server_default=ServerDefault.NOW),
                "NOW requires date, time or datetime",
                False,
                id="now-create-type",
            ),
            pytest.param(
                datetime,
                ColumnField(Integer, server_default=ServerDefault.NOW),
                "matching the column type",
                False,
                id="now-mismatched-column",
            ),
            pytest.param(
                datetime,
                ColumnField(primary_key=True, server_default=ServerDefault.NOW),
                "primary key cannot declare a NOW creation fill",
                True,
                id="now-composite-key-create",
            ),
            pytest.param(
                datetime,
                ColumnField(primary_key=True, server_onupdate="NOW"),
                "cannot declare server_onupdate",
                True,
                id="now-composite-key-update",
            ),
            pytest.param(
                int,
                ColumnField(
                    primary_key=True, autoincrement=True, server_default=ServerDefault.UUID4
                ),
                "mutually exclusive",
                False,
                id="two-store-producers",
            ),
            pytest.param(
                str,
                ColumnField(
                    primary_key=True, derived=KeyHash.sha256(), server_default=ServerDefault.UUID4
                ),
                "mutually exclusive",
                False,
                id="derived-and-server-default",
            ),
            pytest.param(
                int, ColumnField(server_onupdate="tomorrow"), "only supports NOW", False, id="A8"
            ),
            pytest.param(
                int,
                ColumnField(primary_key=True, autoincrement=True, default=0),
                "requires an UNSET default",
                False,
                id="E3",
            ),
            pytest.param(
                str,
                ColumnField(primary_key=True, autoincrement=True),
                "autoincrement requires int",
                False,
                id="autoincrement-type",
            ),
            pytest.param(
                int,
                ColumnField(server_default=ServerDefault.UUID4),
                "UUID4 requires str or UUID",
                False,
                id="uuid4-type",
            ),
            pytest.param(
                str | None,
                ColumnField(primary_key=True, autoincrement=True, nullable=True),
                "primary key cannot be nullable",
                False,
                id="nullable-key-before-creation-type",
            ),
        ],
    )
    def test_inconsistent_declaration_raises(
        self, annotation: object, column: object, message: str, other_key: bool
    ) -> None:
        hints = {"value": annotation}
        namespace = {"__annotations__": hints, "value": column}
        if other_key:
            hints["tenant"] = int
            namespace["tenant"] = ColumnField(primary_key=True)
        with pytest.raises(InvalidType, match=message):
            type("InvalidColumn", (BaseModel,), namespace)
