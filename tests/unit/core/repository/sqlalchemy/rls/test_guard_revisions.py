from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.rls.guard_manifest import (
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


@pytest.fixture
def function_lines() -> dict[int, list[str]]:
    return {number: [f"function of revision {number}"] for number in (1, 2, 3)}


@pytest.fixture
def revisions(function_lines: dict[int, list[str]]) -> GuardRevisions:
    """Three revisions whose functions digests come from `function_lines`; the minimum is 2."""
    released = tuple(
        make(
            GuardRevision,
            number=number,
            catalog={
                check: catalog_digest(lines if check == FUNCTIONS else [])
                for check in CATALOG_CHECKS
            },
        )
        for number, lines in function_lines.items()
    )
    return GuardRevisions(released=released, minimum_compatible=2, audit_revision=3)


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


class TestIdentify:
    def test_a_function_fingerprint_names_its_revision(self) -> None:
        latest = GUARD_REVISIONS.released[-1]

        assert GUARD_REVISIONS.identify(latest.catalog[FUNCTIONS]) == latest.number

    def test_an_unknown_fingerprint_names_no_revision(self) -> None:
        assert GUARD_REVISIONS.identify("0" * 64) is None


class TestRevision:
    def test_a_known_number_gives_its_revision(self, revisions: GuardRevisions) -> None:
        assert revisions.revision(2) is revisions.released[1]

    @pytest.mark.parametrize("number", [None, 0, 999], ids=["none", "zero", "unreleased"])
    def test_an_unknown_number_gives_the_latest(
        self, revisions: GuardRevisions, number: int | None
    ) -> None:
        assert revisions.revision(number) is revisions.latest


class TestAtLeast:
    @pytest.mark.parametrize(
        ("minimum", "expected"),
        [(None, 2), (1, 2), (2, 2), (3, 3)],
        ids=["default", "below", "equal", "above"],
    )
    def test_a_minimum_is_raised_to_the_minimum_compatible(
        self, revisions: GuardRevisions, minimum: int | None, expected: int
    ) -> None:
        assert revisions.at_least(minimum) == expected


class TestRequiredFor:
    @pytest.mark.parametrize(
        ("audited", "expected"), [(True, 3), (False, None)], ids=["audited", "not-audited"]
    )
    def test_only_an_auditing_store_needs_the_audit_revision(
        self, revisions: GuardRevisions, audited: bool, expected: int | None
    ) -> None:
        assert revisions.required_for(audited) == expected

    def test_a_set_that_stops_before_the_audit_revision_still_asks_for_it(
        self, revisions: GuardRevisions
    ) -> None:
        assert revisions.through(2).required_for(True) == 3


class TestRequireInstalled:
    def test_the_installed_guard_is_read_by_its_functions_only(
        self, revisions: GuardRevisions, function_lines: dict[int, list[str]]
    ) -> None:
        executor = RecordingExecutor(function_lines[2])

        revisions.require_installed(executor, GUARD)

        assert executor.calls == [(CATALOG, {"guard": GUARD, "kinds": [FUNCTIONS]})]

    @pytest.mark.parametrize(
        ("installed", "minimum"),
        [(2, None), (2, 2), (3, 3)],
        ids=["default-minimum", "explicit-minimum", "above-minimum"],
    )
    def test_a_guard_at_or_above_the_minimum_is_accepted(
        self,
        revisions: GuardRevisions,
        function_lines: dict[int, list[str]],
        installed: int,
        minimum: int | None,
    ) -> None:
        executor = RecordingExecutor(function_lines[installed])

        assert revisions.require_installed(executor, GUARD, minimum=minimum) is None

    @pytest.mark.parametrize(
        ("installed", "minimum", "needs"),
        [(1, None, 2), (2, 3, 3)],
        ids=["below-default-minimum", "below-explicit-minimum"],
    )
    def test_a_guard_below_the_minimum_is_pending(
        self,
        revisions: GuardRevisions,
        function_lines: dict[int, list[str]],
        installed: int,
        minimum: int | None,
        needs: int,
    ) -> None:
        executor = RecordingExecutor(function_lines[installed])

        with pytest.raises(ConfigError, match=f"guard revision pending.*needs {needs}"):
            revisions.require_installed(executor, GUARD, minimum=minimum)

    def test_a_guard_this_release_does_not_ship_is_refused(self, revisions: GuardRevisions) -> None:
        executor = RecordingExecutor(["a function nobody released"])

        with pytest.raises(ConfigError, match="not one this release"):
            revisions.require_installed(executor, GUARD)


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
    def test_it_keeps_the_revisions_up_to_the_number(self, revisions: GuardRevisions) -> None:
        older = revisions.through(2)

        assert [revision.number for revision in older.released] == [1, 2]

    def test_it_keeps_the_minimum_compatible_revision(self, revisions: GuardRevisions) -> None:
        assert revisions.through(2).minimum_compatible == revisions.minimum_compatible


class TestCatalogProblemsMinimum:
    @pytest.mark.parametrize(
        ("installed", "findings"),
        [(1, [("guard.revision", "1")]), (2, [])],
        ids=["below-minimum", "at-minimum"],
    )
    def test_only_a_guard_below_the_minimum_compatible_revision_is_a_finding(
        self,
        revisions: GuardRevisions,
        function_lines: dict[int, list[str]],
        installed: int,
        findings: list[tuple[str, str]],
    ) -> None:
        problems = catalog_problems({FUNCTIONS: function_lines[installed]}, GUARD, revisions)

        assert [(problem.check, problem.actual) for problem in problems] == findings
