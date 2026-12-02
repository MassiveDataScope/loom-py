"""Unit tests for TimestampedModel."""

from __future__ import annotations

from datetime import datetime

import msgspec
import pytest

from loom.core.model import (
    BaseModel,
    ColumnFieldSpec,
    TimestampedModel,
    get_column_fields,
)
from loom.core.model.enums import ServerDefault, ServerOnUpdate


class Order(TimestampedModel):
    __tablename__ = "orders"
    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    total: float = 0.0


class TestTimestampedModel:
    @pytest.mark.parametrize(
        ("column", "updated"),
        [("created_at", None), ("updated_at", ServerOnUpdate.NOW)],
        ids=["created", "updated"],
    )
    def test_inherits_nullable_server_stamps(
        self, column: str, updated: ServerOnUpdate | None
    ) -> None:
        spec = TimestampedModel.__loom_columns__[column]
        assert (spec.field.server_default, spec.field.server_onupdate) == (
            ServerDefault.NOW,
            updated,
        )
        assert get_column_fields(Order)[column].field.nullable is True

    def test_omits_empty_timestamps_and_keeps_user_fields(self) -> None:
        order = Order(id=1, total=9.99)
        assert msgspec.json.decode(msgspec.json.encode(order)) == {"id": 1, "total": 9.99}

    def test_inherits_timestamps_without_trace_fields(self) -> None:
        names = {field.name for field in msgspec.structs.fields(Order)}
        assert issubclass(Order, BaseModel)
        assert {"created_at", "updated_at"} <= names
        assert names.isdisjoint({"trace_id", "created_trace_id"})


class AcmeEvent(BaseModel):
    __tablename__ = "acme_events"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    created_at: datetime | None = ColumnFieldSpec.created_at()


class AcmeDraft(BaseModel):
    __tablename__ = "acme_drafts"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    updated_at: datetime | None = ColumnFieldSpec.updated_at()


class TestSeparableTimestamps:
    @pytest.mark.parametrize(
        ("model", "column", "absent", "onupdate"),
        [
            (AcmeEvent, "created_at", "updated_at", None),
            (AcmeDraft, "updated_at", "created_at", ServerOnUpdate.NOW),
        ],
        ids=["created-only", "updated-only"],
    )
    def test_accepts_either_timestamp_declaration_on_its_own(
        self, model: type[BaseModel], column: str, absent: str, onupdate: ServerOnUpdate | None
    ) -> None:
        fields = get_column_fields(model)
        assert absent not in fields
        assert (fields[column].field.server_default, fields[column].field.server_onupdate) == (
            ServerDefault.NOW,
            onupdate,
        )
        assert TimestampedModel.__loom_columns__[column] == model.__loom_columns__[column]
