"""Unit tests for TimestampedModel."""

from __future__ import annotations

from datetime import datetime

import msgspec
import pytest

from loom.core.model import (
    BaseModel,
    ColumnFieldSpec,
    ModelDeclaration,
    TimestampedModel,
)
from loom.core.model.enums import ServerDefault, ServerOnUpdate
from loom.testing import make


class Order(TimestampedModel):
    __tablename__ = "orders"
    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    total: float = 0.0


class TestTimestampedModel:
    @pytest.mark.parametrize(
        ("column", "onupdate"),
        [("created_at", None), ("updated_at", ServerOnUpdate.NOW)],
        ids=["created", "updated"],
    )
    def test_stamps_each_timestamp_on_the_server_and_leaves_it_nullable(
        self, column: str, onupdate: ServerOnUpdate | None
    ) -> None:
        field = make(ModelDeclaration, model=Order).column_fields()[column].field

        assert (field.server_default, field.server_onupdate, field.nullable) == (
            ServerDefault.NOW,
            onupdate,
            True,
        )

    def test_omits_default_timestamps_and_keeps_user_fields(self) -> None:
        order = Order(id=1, total=9.99)

        assert msgspec.json.decode(msgspec.json.encode(order)) == {
            "id": 1,
            "total": pytest.approx(9.99),
        }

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
        ("model", "column", "absent"),
        [(AcmeEvent, "created_at", "updated_at"), (AcmeDraft, "updated_at", "created_at")],
        ids=["created-only", "updated-only"],
    )
    def test_a_model_declares_one_timestamp_as_the_timestamped_model_does(
        self, model: type[BaseModel], column: str, absent: str
    ) -> None:
        fields = make(ModelDeclaration, model=model).column_fields()

        assert absent not in fields
        assert model.__loom_columns__[column] == TimestampedModel.__loom_columns__[column]
