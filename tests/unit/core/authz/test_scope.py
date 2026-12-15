from __future__ import annotations

import pytest

from loom.core.authz import Scope
from loom.testing import make

ROOT = Scope.root()
T = Scope.from_segments("T")
TX = Scope.from_segments("T", "x")
TXY = Scope.from_segments("T", "x", "y")
TZ = Scope.from_segments("T", "z")
U = Scope.from_segments("U")

COVERS = {
    ROOT: {ROOT, T, TX, TXY, TZ, U},
    T: {T, TX, TXY, TZ},
    TX: {TX, TXY},
    TXY: {TXY},
    TZ: {TZ},
    U: {U},
}

PAIRS = [(a, b, b in covered) for a, covered in COVERS.items() for b in COVERS]


class TestScope:
    @pytest.mark.parametrize(("outer", "inner", "expected"), PAIRS, ids=lambda v: str(v))
    def test_coverage_truth_table(self, outer: Scope, inner: Scope, expected: bool) -> None:
        assert outer.covers(inner) is expected

    @pytest.mark.parametrize(
        ("scopes", "expected"),
        [((), False), ((TXY, TZ), False), ((TX, TX), False), ((TZ, T), True), ((ROOT,), True)],
        ids=["empty", "sibling-or-descendant", "duplicate-equals", "ancestor", "root"],
    )
    def test_is_below_any(self, scopes: tuple[Scope, ...], expected: bool) -> None:
        scope = make(Scope, path=TX.path)

        below = scope.is_below_any(scopes)

        assert below is expected

    def test_child_extends_the_path(self) -> None:
        assert T.child("x", "y") == TXY
        assert ROOT.child("T") == T

    @pytest.mark.parametrize("scope", [ROOT, T, TXY])
    def test_parse_reads_back_the_rendered_text(self, scope: Scope) -> None:
        assert Scope.parse(str(scope)) == scope

    @pytest.mark.parametrize("text", ["", "T", "/T/", "//", "/T//x"])
    def test_parse_rejects_malformed_text(self, text: str) -> None:
        with pytest.raises(ValueError):
            Scope.parse(text)

    def test_any_sequence_of_segments_becomes_a_hashable_path(self) -> None:
        segments = ["T", "x"]
        scope = Scope(segments)
        segments.append("y")

        assert scope == TX
        assert hash(scope) == hash(TX)

    @pytest.mark.parametrize("path", ["acme", ("T", 1)])
    def test_rejects_a_bare_string_or_a_non_string_segment(self, path: object) -> None:
        with pytest.raises(TypeError):
            Scope(path)  # type: ignore[arg-type]

    def test_scopes_sort_by_path(self) -> None:
        assert sorted([U, TX, ROOT, T]) == [ROOT, T, TX, U]

    @pytest.mark.parametrize(("scope", "text"), [(ROOT, "/"), (T, "/T"), (TXY, "/T/x/y")])
    def test_renders_as_a_path(self, scope: Scope, text: str) -> None:
        assert str(scope) == text

    def test_from_segments_requires_a_segment(self) -> None:
        with pytest.raises(ValueError, match="root"):
            Scope.from_segments()

    @pytest.mark.parametrize("segments", [("",), ("T", ""), ("T", "a/b")])
    def test_rejects_invalid_segments(self, segments: tuple[str, ...]) -> None:
        with pytest.raises(ValueError, match="segment"):
            Scope.from_segments(*segments)

    def test_child_rejects_invalid_segments(self) -> None:
        with pytest.raises(ValueError, match="segment"):
            T.child("")
