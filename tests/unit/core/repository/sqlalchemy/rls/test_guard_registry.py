from __future__ import annotations

import pytest

from loom.core.model.privilege import READ_WRITE
from loom.core.model.scoped import ScopedTable, ScopedTables
from loom.stores.sqlalchemy.rls.registry import GuardRegistry, RegisteredTable

SCOPED = ScopedTables(
    (
        ScopedTable(None, "notes", (), READ_WRITE),
        ScopedTable(None, "events", (), READ_WRITE, partition_by="at"),
    )
)


def _registry(*tables: tuple[str, str | None]) -> GuardRegistry:
    return GuardRegistry(tuple(RegisteredTable(name, parent, True) for name, parent in tables))


class TestDrift:
    @pytest.mark.parametrize(
        ("registry", "missing", "extra", "drifted"),
        [
            (
                _registry(("notes", None), ("events", None), ("events_p1", "events")),
                set(),
                set(),
                False,
            ),
            (_registry(("notes", None)), {"events"}, set(), True),
            (
                _registry(("notes", None), ("events", None), ("notes_p1", "notes")),
                set(),
                {"notes_p1"},
                True,
            ),
            (
                _registry(("notes", None), ("events", None), ("logs_p1", "logs")),
                set(),
                {"logs_p1"},
                True,
            ),
            (
                _registry(("notes", None), ("events", None), ("events_p1", None)),
                set(),
                {"events_p1"},
                True,
            ),
        ],
        ids=[
            "partition-stands-for-its-parent",
            "missing",
            "partition-of-a-plain-table",
            "parent-is-not-a-scoped-table",
            "parent-outside-the-application-schema",
        ],
    )
    def test_names_what_the_registry_lacks_and_holds_beyond_the_model(
        self, registry: GuardRegistry, missing: set[str], extra: set[str], drifted: bool
    ) -> None:
        drift = registry.drift(SCOPED)

        assert (drift.missing, drift.extra, bool(drift)) == (missing, extra, drifted)
