"""Standalone SQLAlchemy tables preserve declared column names and types."""

from __future__ import annotations

from datetime import date, time
from decimal import Decimal
from enum import Enum, StrEnum
from typing import Annotated, Any, Literal

import msgspec
import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects import postgresql

from loom.core.model import BaseModel, ColumnField, LoomStruct, Numeric, String
from loom.core.model.enums import Cardinality
from loom.core.model.relation import RelationField
from loom.stores.sqlalchemy.schema import SqlCompilation, compile_model, get_compiled


class AcmeTableShade(StrEnum):
    LIGHT = "light"
    DARK = "dark"


class _Mode(Enum):
    AUTO = "auto"


class _Owner(LoomStruct):
    id: int


class _Meter(BaseModel):
    __tablename__ = "sa_table_for_meters"

    id: int = ColumnField(primary_key=True)
    label: str = ColumnField(String(12), unique=True, default="m")
    amount: Annotated[Decimal, Numeric(precision=12, scale=2)]
    shade: AcmeTableShade
    taken_on: date
    opens_at: time
    blob: bytes
    owner_id: int
    owner: _Owner | None = RelationField(
        foreign_key="owners.id", cardinality=Cardinality.MANY_TO_ONE
    )


class TestSaTableColumns:
    def test_the_columns_are_the_column_fields_in_order_with_declared_types(self) -> None:
        table = SqlCompilation().sa_table_for(_Meter, "meters")
        dialect = postgresql.dialect()
        columns = [(column.name, column.type.compile(dialect=dialect)) for column in table.columns]

        assert table.name == "meters"
        assert columns == [
            ("id", "BIGINT"),
            ("label", "VARCHAR(12)"),
            ("amount", "NUMERIC(12, 2)"),
            ("shade", "VARCHAR"),
            ("taken_on", "DATE"),
            ("opens_at", "TIME WITHOUT TIME ZONE"),
            ("blob", "BYTEA"),
            ("owner_id", "BIGINT"),
        ]

    def test_keys_constraints_defaults_and_nullability_are_not_carried(self) -> None:
        table = SqlCompilation().sa_table_for(_Meter, "meters")
        compiled = compile_model(_Meter, metadata=MetaData()).__table__

        assert not compiled.c.owner_id.nullable
        assert list(table.primary_key.columns) == []
        assert table.constraints == {table.primary_key}
        assert table.indexes == set()
        assert all(
            column.default is None and column.server_default is None for column in table.columns
        )
        assert all(column.nullable for column in table.columns)

    def test_the_table_is_bound_to_a_fresh_metadata_and_registered_nowhere(self) -> None:
        class _Plain(msgspec.Struct):
            reading_id: int

        compiler = SqlCompilation()
        first = compiler.sa_table_for(_Plain, "readings")
        second = compiler.sa_table_for(_Plain, "readings")

        assert first is not second
        assert first.metadata is not second.metadata
        assert list(first.metadata.tables) == ["readings"]
        assert not compiler.metadata.tables
        assert get_compiled(_Plain) is None


class _UndeclaredMode(LoomStruct):
    mode: _Mode


class _UndeclaredAmount(LoomStruct):
    amount: Decimal


class _UndeclaredKind(LoomStruct):
    kind: Literal["first", "second"]


class TestSaTableUndeclaredFields:
    @pytest.mark.parametrize(
        ("struct_cls", "field"),
        [
            (_UndeclaredMode, "_UndeclaredMode.mode"),
            (_UndeclaredAmount, "_UndeclaredAmount.amount"),
            (_UndeclaredKind, "_UndeclaredKind.kind"),
        ],
        ids=["plain_enum", "decimal", "literal"],
    )
    def test_a_field_without_a_declared_column_type_is_refused(
        self, struct_cls: type[Any], field: str
    ) -> None:
        with pytest.raises(ValueError, match=rf"^{field}: no column type is inferred"):
            SqlCompilation().sa_table_for(struct_cls, "t")
