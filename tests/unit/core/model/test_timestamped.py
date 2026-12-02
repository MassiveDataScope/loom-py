"""Unit tests for TimestampedModel."""

from __future__ import annotations

from datetime import datetime

import msgspec
import pytest

from loom.core.model import (
    BaseModel,
    CreatedAtField,
    ModelDeclaration,
    TimestampedModel,
    UpdatedAtField,
)
from loom.core.model.enums import ServerDefault, ServerOnUpdate
from loom.core.model.field import ColumnField
from loom.testing import make


class Order(TimestampedModel):
    __tablename__ = "orders"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    total: float = 0.0


class TestTimestampedModelFields:
    @pytest.mark.parametrize(
        "column",
        [
            pytest.param("created_at", id="created_at_server_default_is_now"),
            pytest.param("updated_at", id="updated_at_server_default_is_now"),
        ],
    )
    def test_timestamp_server_default_is_now(self, column: str) -> None:
        spec = TimestampedModel.__loom_columns__[column]
        assert spec.field.server_default == ServerDefault.NOW

    def test_updated_at_server_onupdate_is_now(self) -> None:
        spec = TimestampedModel.__loom_columns__["updated_at"]
        assert spec.field.server_onupdate == ServerOnUpdate.NOW

    @pytest.mark.parametrize("column", ["created_at", "updated_at"], ids=["created", "updated"])
    def test_inherited_timestamp_is_nullable(self, column: str) -> None:
        fields = make(ModelDeclaration, model=Order).column_fields()

        assert fields[column].field.nullable is True


class TestTimestampedModelSerialization:
    def test_omits_default_timestamps_and_keeps_user_fields(self) -> None:
        order = Order(id=1, total=9.99)

        assert msgspec.json.decode(msgspec.json.encode(order)) == {
            "id": 1,
            "total": pytest.approx(9.99),
        }


class TestTimestampedModelInheritance:
    def test_is_subclass_of_base_model(self) -> None:
        assert issubclass(Order, BaseModel)

    def test_user_model_inherits_timestamps(self) -> None:
        field_names = {f.name for f in msgspec.structs.fields(Order)}
        assert {"created_at", "updated_at"} <= field_names

    def test_no_trace_id_field(self) -> None:
        """trace_id must not be in the model — it belongs to observability."""
        field_names = {f.name for f in msgspec.structs.fields(Order)}
        assert field_names.isdisjoint({"trace_id", "created_trace_id"})


class AcmeEvent(BaseModel):
    __tablename__ = "acme_events"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    created_at: datetime | None = CreatedAtField()


class AcmeDraft(BaseModel):
    __tablename__ = "acme_drafts"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    updated_at: datetime | None = UpdatedAtField()


class TestSeparableTimestamps:
    def test_a_model_can_declare_only_the_creation_time(self) -> None:
        fields = make(ModelDeclaration, model=AcmeEvent).column_fields()

        assert "updated_at" not in fields
        assert fields["created_at"].field.server_default == ServerDefault.NOW
        assert fields["created_at"].field.server_onupdate is None

    def test_a_model_can_declare_only_the_update_time(self) -> None:
        fields = make(ModelDeclaration, model=AcmeDraft).column_fields()

        assert "created_at" not in fields
        assert fields["updated_at"].field.server_default == ServerDefault.NOW
        assert fields["updated_at"].field.server_onupdate == ServerOnUpdate.NOW

    def test_the_timestamped_model_declares_both_fields_the_same_way(self) -> None:
        assert (
            TimestampedModel.__loom_columns__["created_at"]
            == AcmeEvent.__loom_columns__["created_at"]
        )
        assert (
            TimestampedModel.__loom_columns__["updated_at"]
            == AcmeDraft.__loom_columns__["updated_at"]
        )
