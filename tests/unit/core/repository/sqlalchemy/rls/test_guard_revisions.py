from __future__ import annotations

import ast
from importlib.util import resolve_name
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import loom.stores.sqlalchemy.rls.catalog as guard_catalog
import loom.stores.sqlalchemy.rls.guard_manifest as manifest
from loom.core.config import ConfigError
from loom.core.errors import InvalidValue
from loom.stores.sqlalchemy.rls.guard_manifest import (
    CATALOG_CHECKS,
    FUNCTIONS,
    GUARD_REVISIONS,
    GuardRevision,
    GuardRevisions,
    catalog_digest,
)
from loom.stores.sqlalchemy.rls.integrity import GuardCatalog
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


class ScriptedExecutor:
    """A `SyncExecutor` that answers every statement with the catalogue lines it was given."""

    def __init__(self, lines: list[str]) -> None:
        self._rows = [SimpleNamespace(line=line) for line in lines]

    def execute(self, statement: Any, parameters: Any = None, /) -> Any:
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


class TestRequiredFor:
    @pytest.mark.parametrize(
        ("audited", "minimum", "expected"),
        [(True, None, 3), (False, None, None), (True, 2, 3), (False, 2, 2), (True, 4, 4)],
        ids=["audited", "not-audited", "audited-low", "not-audited-minimum", "audited-high"],
    )
    def test_only_an_auditing_store_raises_the_call_minimum_to_the_audit_revision(
        self, revisions: GuardRevisions, audited: bool, minimum: int | None, expected: int | None
    ) -> None:
        assert revisions.required_for(audited=audited, minimum=minimum) == expected

    def test_a_set_that_stops_before_the_audit_revision_still_asks_for_it(
        self, revisions: GuardRevisions
    ) -> None:
        assert revisions.as_of(2).required_for(audited=True) == 3


class TestRequireFunctions:
    @pytest.mark.parametrize(
        ("installed", "minimum"),
        [(2, None), (2, 2), (3, 3), (2, 1)],
        ids=["default-minimum", "explicit-minimum", "above-minimum", "explicit-below-compatible"],
    )
    def test_a_guard_at_or_above_the_minimum_is_accepted(
        self,
        revisions: GuardRevisions,
        function_lines: dict[int, list[str]],
        installed: int,
        minimum: int | None,
    ) -> None:
        accepted = revisions.require_functions(function_lines[installed], GUARD, minimum=minimum)

        assert accepted is None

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
        with pytest.raises(ConfigError, match=f"guard revision pending.*needs {needs}"):
            revisions.require_functions(function_lines[installed], GUARD, minimum=minimum)

    def test_a_guard_this_release_does_not_ship_is_refused(self, revisions: GuardRevisions) -> None:
        with pytest.raises(ConfigError, match="not one this release"):
            revisions.require_functions(["a function nobody released"], GUARD)


class TestRequireInstalledRevision:
    def test_a_guard_whose_catalogue_matches_a_released_revision_is_accepted(
        self, revisions: GuardRevisions, function_lines: dict[int, list[str]]
    ) -> None:
        executor = ScriptedExecutor(function_lines[2])

        accepted = revisions.require_functions(guard_catalog.function_lines(executor, GUARD), GUARD)

        assert accepted is None

    def test_a_guard_whose_catalogue_matches_no_released_revision_is_refused(
        self, revisions: GuardRevisions
    ) -> None:
        executor = ScriptedExecutor(["a function nobody released"])

        with pytest.raises(ConfigError, match="not one this release"):
            revisions.require_functions(guard_catalog.function_lines(executor, GUARD), GUARD)

    def test_a_guard_below_the_minimum_is_pending(
        self, revisions: GuardRevisions, function_lines: dict[int, list[str]]
    ) -> None:
        executor = ScriptedExecutor(function_lines[1])

        with pytest.raises(ConfigError, match="guard revision pending"):
            revisions.require_functions(guard_catalog.function_lines(executor, GUARD), GUARD)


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


class TestAsOf:
    def test_it_keeps_the_revisions_up_to_the_number(self, revisions: GuardRevisions) -> None:
        older = revisions.as_of(2)

        assert [revision.number for revision in older.released] == [1, 2]

    @pytest.mark.parametrize(
        ("number", "expected"), [(2, 2), (1, 1)], ids=["kept", "lowered-to-the-number"]
    )
    def test_the_minimum_compatible_revision_is_one_of_the_kept(
        self, revisions: GuardRevisions, number: int, expected: int
    ) -> None:
        assert revisions.as_of(number).minimum_compatible == expected

    @pytest.mark.parametrize("number", [0, -1], ids=["zero", "negative"])
    def test_a_number_that_leaves_no_revision_is_refused(
        self, revisions: GuardRevisions, number: int
    ) -> None:
        with pytest.raises(InvalidValue, match="no guard revision"):
            revisions.as_of(number)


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
        catalog = make(
            GuardCatalog,
            guard=GUARD,
            lines={FUNCTIONS: tuple(function_lines[installed])},
            objects=(),
            missing_event_triggers=(),
        )
        problems = catalog.problems(owner="owner", revisions=revisions)

        assert [(problem.check, problem.actual) for problem in problems] == findings


class TestGuardManifestDependencies:
    def test_the_manifest_imports_neither_sqlalchemy_nor_a_store_module(self) -> None:
        tree = ast.parse(Path(manifest.__file__).read_text(encoding="utf-8"))
        imported: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                source = resolve_name("." * node.level + (node.module or ""), manifest.__package__)
                imported.add(source)
                imported.update(f"{source}.{alias.name}" for alias in node.names)

        assert not {name for name in imported if name.startswith(("sqlalchemy", "loom.stores"))}
