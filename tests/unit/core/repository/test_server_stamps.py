"""Operation-specific fills in the compiled record contract."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

import pytest

from loom.core.model import StoreFill
from loom.core.stores.repository.record import RecordWrites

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
        writes = RecordWrites(StampedRecord, {}, destination_fills=frozenset({StoreFill.NOW}))

        assert writes.patch(1, command).store_fills == columns

    def test_E2_store_fills_are_omitted_from_input(self) -> None:
        writes = RecordWrites(StampedRecord, {}, destination_fills=frozenset({StoreFill.NOW}))
        supplied = {"id": 1, "label": "new", "created_at": datetime(2000, 1, 1, tzinfo=UTC)}

        assert writes.creation(supplied).values == {"id": 1, "label": "new"}

    def test_materializing_two_now_fills_reads_the_clock_once(self) -> None:
        now = datetime(2026, 1, 3, 12, tzinfo=UTC)
        clock = iter((now,)).__next__
        writes = RecordWrites(StampedRecord, {StoreFill.NOW: clock})
        values = writes.materialize(writes.creation({"id": 1, "label": "new"}))

        assert (values["created_at"], values["updated_at"]) == (now, now)

    def test_materializing_uuid_fills_preserves_declared_types_without_a_clock_read(self) -> None:
        clock = iter(()).__next__
        key = UUID("4698adca-ea44-4f89-94ba-168fef3d75b6")
        writes = RecordWrites(UuidRecord, {StoreFill.NOW: clock, StoreFill.UUID4: lambda: key})
        values = writes.materialize(writes.creation({}))

        assert (values["id"], values["code"]) == ("4698adca-ea44-4f89-94ba-168fef3d75b6", key)
