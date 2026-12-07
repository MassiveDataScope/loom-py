"""Operation-specific fills in the compiled record contract."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

import msgspec
import pytest

from loom.core.errors import InvalidUse
from loom.core.model import BaseModel, ColumnField, ColumnType, DateTime, ServerDefault, StoreFill
from loom.core.model.types import ColumnKind
from loom.core.stores.repository.record import RecordWrites, WriteCapabilities
from loom.testing import InMemoryRepository, make

from .contract._doubles import StampedRecord, UuidRecord


class TestRecordFills:
    @pytest.mark.parametrize(
        ("command", "columns"),
        [
            pytest.param({}, {}, id="C7"),
            pytest.param({"label": "revised"}, {"updated_at": StoreFill.NOW}, id="A7"),
        ],
    )
    def test_patch_only_requests_fills_for_a_write(
        self, command: dict[str, str], columns: dict[str, StoreFill]
    ) -> None:
        writes = RecordWrites(StampedRecord, make(WriteCapabilities, clock=None))

        assert writes.patch(1, command).store_fills == columns

    def test_E2_store_fills_are_omitted_from_input(self) -> None:
        writes = RecordWrites(StampedRecord, make(WriteCapabilities, clock=None))
        supplied = {"id": 1, "label": "new", "created_at": datetime(2000, 1, 1, tzinfo=UTC)}

        assert writes.creation(supplied).values == {"id": 1, "label": "new"}

    def test_materializing_two_now_fills_reads_the_clock_once(self) -> None:
        now = datetime(2026, 1, 3, 12, tzinfo=UTC)
        clock = iter((now,)).__next__
        writes = RecordWrites(StampedRecord, make(WriteCapabilities, clock=clock))
        values = writes.materialize(writes.creation({"id": 1, "label": "new"}))

        assert (values["created_at"], values["updated_at"]) == (now, now)

    def test_materializing_uuid_fills_preserves_declared_types_without_a_clock_read(self) -> None:
        clock = iter(()).__next__
        writes = RecordWrites(UuidRecord, make(WriteCapabilities, clock=clock))
        values = writes.materialize(writes.creation({}))

        assert isinstance(values["id"], str)
        assert isinstance(values["code"], UUID)

    @pytest.mark.parametrize(
        "constraint",
        [msgspec.Meta(max_length=5), msgspec.Meta(pattern="^fixed$")],
        ids=["length", "pattern"],
    )
    def test_uuid_generation_must_fit_the_model_at_construction(
        self, constraint: msgspec.Meta
    ) -> None:
        model = type(
            "ShortUuid",
            (BaseModel,),
            {
                "__annotations__": {"id": Annotated[str, constraint]},
                "id": ColumnField(primary_key=True, server_default=ServerDefault.UUID4),
            },
        )

        with pytest.raises(InvalidUse, match=r"ShortUuid\.id: uuid4 cannot satisfy"):
            InMemoryRepository(model)

    def test_uuid_generation_must_fit_the_column_width(self) -> None:
        class NarrowKey(BaseModel):
            id: str = ColumnField(
                ColumnType(ColumnKind.STRING, kwargs=(("length", 5),)),
                primary_key=True,
                server_default=ServerDefault.UUID4,
            )

        with pytest.raises(InvalidUse, match=r"NarrowKey\.id: uuid4 cannot satisfy"):
            InMemoryRepository(NarrowKey)

    def test_client_clock_must_fit_the_field_timezone(self) -> None:
        class LocalStamp(BaseModel):
            id: int = ColumnField(primary_key=True)
            stamp: Annotated[datetime, msgspec.Meta(tz=False)] = ColumnField(
                DateTime(tz=True), server_default=ServerDefault.NOW
            )

        with pytest.raises(InvalidUse, match=r"LocalStamp\.stamp: now cannot satisfy"):
            InMemoryRepository(LocalStamp)
