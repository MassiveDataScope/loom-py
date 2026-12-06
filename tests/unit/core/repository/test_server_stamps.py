"""Operation-specific fills in the compiled record contract."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from loom.core.model import StoreFill
from loom.core.stores.repository.record import RecordWrites
from loom.testing import make

from .contract.conftest import StampedRecord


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
        writes = make(RecordWrites, model=StampedRecord, generators=frozenset({StoreFill.NOW}))

        assert writes.patch(1, command).store_fills == columns

    def test_E2_store_fills_are_omitted_from_input(self) -> None:
        writes = make(RecordWrites, model=StampedRecord, generators=frozenset({StoreFill.NOW}))
        supplied = {"id": 1, "label": "new", "created_at": datetime(2000, 1, 1, tzinfo=UTC)}

        assert writes.creation(supplied).values == {"id": 1, "label": "new"}
