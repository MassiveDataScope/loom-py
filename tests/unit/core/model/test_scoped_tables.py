from __future__ import annotations

import pytest

from loom.core.errors import InvalidValue
from loom.core.model.scoped import ScopedTable, ScopedTables
from loom.testing import make

NOTES = make(ScopedTable, name="notes", partition_by=None)
EVENTS = make(ScopedTable, name="events", partition_by="at")


class TestScopedTables:
    @pytest.mark.parametrize(
        ("name", "table"),
        [("events", EVENTS), ("notes", None), ("absent", None)],
        ids=["partitioned", "plain", "absent"],
    )
    def test_partitioned_finds_only_a_range_partitioned_table(
        self, name: str, table: ScopedTable | None
    ) -> None:
        assert ScopedTables((NOTES, EVENTS)).partitioned(name) == table

    def test_by_name_is_a_read_only_view(self) -> None:
        with pytest.raises(TypeError):
            ScopedTables((NOTES,)).by_name["events"] = EVENTS  # type: ignore[index]

    @pytest.mark.parametrize(
        "repeated",
        [make(ScopedTable, schema="other", name="notes"), NOTES],
        ids=["another-schema", "the-same-table"],
    )
    def test_two_tables_may_not_share_a_name(self, repeated: ScopedTable) -> None:
        with pytest.raises(InvalidValue, match="'notes'"):
            ScopedTables((NOTES, repeated))
