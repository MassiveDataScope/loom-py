from __future__ import annotations

import pytest

from loom.core.errors import InvalidValue
from loom.core.model import BaseModel, RowScoped, ScopedField
from loom.core.model.introspection import scope_columns
from loom.core.model.scoped import ScopeColumn, ScopedTable, ScopedTables
from loom.core.model.types import String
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


class AcmeOrderedNote(BaseModel, RowScoped):
    __tablename__ = "ordered_notes"
    order: str = ScopedField(String(36), primary_key=True, scope="holder")


class TestScopeColumn:
    @pytest.mark.parametrize(
        ("column", "on", "match"),
        [("Bad-Col", "both", "identifier"), ("key", "never", "reach")],
        ids=["column-not-an-identifier", "unknown-reach"],
    )
    def test_an_invalid_scope_is_rejected_when_built(
        self, column: str, on: str, match: str
    ) -> None:
        with pytest.raises(InvalidValue, match=match):
            ScopeColumn("holder", column, on, elevable=False)  # type: ignore[arg-type]

    def test_a_scoped_column_postgres_would_not_keep_is_refused_without_a_guard(self) -> None:
        with pytest.raises(InvalidValue, match="identifier"):
            scope_columns(AcmeOrderedNote)
