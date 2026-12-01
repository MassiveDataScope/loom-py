from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.rls.guard_manifest import (
    AUDIT_GUARD_REVISION,
    CATALOG,
    FUNCTIONS,
    GUARD_REVISIONS,
    GuardRevision,
    GuardRevisions,
    catalog_digest,
)
from loom.stores.sqlalchemy.rls.integrity import CATALOG_CHECKS, catalog_problems
from loom.testing import make

GUARD = "loom_guard_s1"


def _revision(number: int) -> GuardRevision:
    functions = [f"function of revision {number}"]
    return make(
        GuardRevision,
        number=number,
        sha256=f"{number}" * 64,
        catalog={
            check: catalog_digest(functions if check == FUNCTIONS else [])
            for check in CATALOG_CHECKS
        },
    )


def _lines_of(number: int) -> dict[str, list[str]]:
    return {FUNCTIONS: [f"function of revision {number}"]}


def _revisions(*numbers: int, minimum_compatible: int = 1) -> GuardRevisions:
    return GuardRevisions(
        released=tuple(_revision(number) for number in numbers),
        minimum_compatible=minimum_compatible,
    )


class RecordingExecutor:
    """A `SyncExecutor` that records its statements and answers the lines it was given."""

    def __init__(self, lines: list[str]) -> None:
        self.calls: list[tuple[Any, Any]] = []
        self._rows = [SimpleNamespace(line=line) for line in lines]

    def execute(self, statement: Any, parameters: Any = None, /) -> Any:
        self.calls.append((statement, parameters))
        return self._rows


class TestReleasedRevisions:
    def test_every_revision_pins_every_catalog_check(self) -> None:
        for revision in GUARD_REVISIONS.released:
            assert set(revision.catalog) == set(CATALOG_CHECKS)

    def test_the_minimum_compatible_revision_is_a_released_one(self) -> None:
        released = {revision.number for revision in GUARD_REVISIONS.released}

        assert GUARD_REVISIONS.minimum_compatible in released

    def test_the_latest_revision_is_the_last_released(self) -> None:
        assert GUARD_REVISIONS.latest is GUARD_REVISIONS.released[-1]


class TestIdentify:
    def test_a_function_fingerprint_names_its_revision(self) -> None:
        latest = GUARD_REVISIONS.latest

        assert GUARD_REVISIONS.identify(latest.catalog[FUNCTIONS]) == latest.number

    def test_an_unknown_fingerprint_names_no_revision(self) -> None:
        assert GUARD_REVISIONS.identify("0" * 64) is None


class TestRevision:
    def test_a_known_number_gives_its_revision(self) -> None:
        assert GUARD_REVISIONS.revision(1) is GUARD_REVISIONS.released[0]

    @pytest.mark.parametrize("number", [None, 0, 999], ids=["none", "zero", "unreleased"])
    def test_an_unknown_number_gives_the_latest(self, number: int | None) -> None:
        assert GUARD_REVISIONS.revision(number) is GUARD_REVISIONS.latest


class TestAtLeast:
    @pytest.mark.parametrize(
        ("minimum", "expected"),
        [(None, 2), (1, 2), (2, 2), (3, 3)],
        ids=["default", "below", "equal", "above"],
    )
    def test_a_minimum_is_raised_to_the_minimum_compatible(
        self, minimum: int | None, expected: int
    ) -> None:
        assert _revisions(1, 2, 3, minimum_compatible=2).at_least(minimum) == expected


class TestRequiredFor:
    def test_an_auditing_store_needs_the_audit_revision(self) -> None:
        assert GUARD_REVISIONS.required_for(True) == AUDIT_GUARD_REVISION

    def test_a_store_without_audit_takes_any_revision(self) -> None:
        assert GUARD_REVISIONS.required_for(False) is None


class TestRequire:
    def test_a_guard_below_the_minimum_revision_is_pending(self) -> None:
        with pytest.raises(ConfigError, match="guard revision pending"):
            GUARD_REVISIONS.require(1, GUARD, minimum=2)

    def test_an_unknown_guard_is_refused(self) -> None:
        with pytest.raises(ConfigError, match="not one this release"):
            GUARD_REVISIONS.require(None, GUARD, minimum=1)

    def test_a_guard_at_the_minimum_revision_is_accepted(self) -> None:
        assert GUARD_REVISIONS.require(1, GUARD, minimum=1) is None


class TestRequireInstalled:
    def test_the_installed_guard_is_read_by_its_functions_only(self) -> None:
        executor = RecordingExecutor(_lines_of(2)[FUNCTIONS])

        _revisions(1, 2).require_installed(executor, GUARD)

        assert executor.calls == [(CATALOG, {"guard": GUARD, "kinds": [FUNCTIONS]})]

    def test_a_guard_below_the_minimum_is_pending(self) -> None:
        executor = RecordingExecutor(_lines_of(1)[FUNCTIONS])

        with pytest.raises(ConfigError, match="guard revision pending"):
            _revisions(1, 2).require_installed(executor, GUARD, minimum=2)

    def test_the_minimum_defaults_to_the_minimum_compatible(self) -> None:
        executor = RecordingExecutor(_lines_of(1)[FUNCTIONS])

        with pytest.raises(ConfigError, match="needs 2"):
            _revisions(1, 2, minimum_compatible=2).require_installed(executor, GUARD)

    def test_a_guard_this_release_does_not_ship_is_refused(self) -> None:
        executor = RecordingExecutor(["a function nobody released"])

        with pytest.raises(ConfigError, match="not one this release"):
            _revisions(1, 2).require_installed(executor, GUARD)

    def test_a_guard_at_the_minimum_is_accepted(self) -> None:
        executor = RecordingExecutor(_lines_of(2)[FUNCTIONS])

        assert _revisions(1, 2).require_installed(executor, GUARD, minimum=2) is None


class TestPending:
    def test_a_fresh_guard_needs_every_revision(self) -> None:
        assert GUARD_REVISIONS.pending({}) == GUARD_REVISIONS.released

    def test_a_current_guard_needs_no_revision(self) -> None:
        applied = {revision.number: revision.sha256 for revision in GUARD_REVISIONS.released}

        assert GUARD_REVISIONS.pending(applied) == ()

    def test_a_revision_this_release_does_not_know_is_refused(self) -> None:
        applied = {revision.number: revision.sha256 for revision in GUARD_REVISIONS.released}
        applied[GUARD_REVISIONS.latest.number + 1] = "0" * 64

        with pytest.raises(ConfigError, match="does not know"):
            GUARD_REVISIONS.pending(applied)

    def test_a_revision_recorded_with_another_digest_is_refused(self) -> None:
        applied = {GUARD_REVISIONS.released[0].number: "0" * 64}

        with pytest.raises(ConfigError, match="different digest"):
            GUARD_REVISIONS.pending(applied)


class TestThrough:
    def test_it_keeps_the_revisions_up_to_the_number(self) -> None:
        older = GUARD_REVISIONS.through(2)

        assert [revision.number for revision in older.released] == [1, 2]

    def test_it_keeps_the_minimum_compatible_revision(self) -> None:
        older = _revisions(1, 2, 3, minimum_compatible=2).through(2)

        assert older.minimum_compatible == 2


class TestCatalogProblemsMinimum:
    def test_a_guard_below_the_minimum_compatible_revision_is_a_finding(self) -> None:
        revisions = _revisions(1, 2, minimum_compatible=2)

        problems = catalog_problems(_lines_of(1), GUARD, revisions)

        assert [(problem.check, problem.actual) for problem in problems] == [
            ("guard.revision", "1")
        ]

    def test_a_guard_at_the_minimum_compatible_revision_is_clean(self) -> None:
        revisions = _revisions(1, 2, minimum_compatible=2)

        assert catalog_problems(_lines_of(2), GUARD, revisions) == []
