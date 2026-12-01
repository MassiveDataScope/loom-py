from __future__ import annotations

import pytest

from loom.core.model.privilege import READ_WRITE
from loom.core.model.scoped import RegistryDrift, ScopedTable, ScopedTables

NOTES = ScopedTable(None, "notes", (), READ_WRITE)
EVENTS = ScopedTable(None, "events", (), READ_WRITE, partition_by="at")
NONE: frozenset[str] = frozenset()


@pytest.fixture
def scoped() -> ScopedTables:
    return ScopedTables((NOTES, EVENTS))


class TestRegistryDrift:
    @pytest.mark.parametrize(
        ("registered", "drift"),
        [
            ({"notes": None, "events": None, "events_p1": "events"}, RegistryDrift(NONE, NONE)),
            ({"notes": None}, RegistryDrift(frozenset({"events"}), NONE)),
            (
                {"notes": None, "events": None, "notes_p1": "notes", "stray": None},
                RegistryDrift(NONE, frozenset({"notes_p1", "stray"})),
            ),
        ],
        ids=["partition-stands-for-its-parent", "missing", "extra"],
    )
    def test_names_what_the_registry_lacks_and_holds_beyond_the_tables(
        self, scoped: ScopedTables, registered: dict[str, str | None], drift: RegistryDrift
    ) -> None:
        assert scoped.registry_drift(registered) == drift

    @pytest.mark.parametrize(
        ("drift", "drifted"),
        [
            (RegistryDrift(NONE, NONE), False),
            (RegistryDrift(frozenset({"notes"}), NONE), True),
            (RegistryDrift(NONE, frozenset({"stray"})), True),
        ],
        ids=["none", "missing", "extra"],
    )
    def test_is_truthy_only_when_a_table_differs(self, drift: RegistryDrift, drifted: bool) -> None:
        assert bool(drift) is drifted


class TestPartitioned:
    @pytest.mark.parametrize(
        ("name", "table"),
        [("events", EVENTS), ("notes", None), ("absent", None)],
        ids=["partitioned", "plain", "absent"],
    )
    def test_finds_only_a_range_partitioned_table(
        self, scoped: ScopedTables, name: str, table: ScopedTable | None
    ) -> None:
        assert scoped.partitioned(name) == table
