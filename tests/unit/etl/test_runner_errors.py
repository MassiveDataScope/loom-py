"""Tests for InvalidStageError."""

from __future__ import annotations

import pickle

import pytest

from loom.etl.compiler import InvalidStageError


class TestInvalidStageError:
    def test_invalid_stage_error_message_lists_the_unknown_names_sorted(self) -> None:
        error = InvalidStageError(frozenset({"MissingStep", "MissingProcess"}))

        assert str(error).startswith(
            "Unknown step or process names: ['MissingProcess', 'MissingStep']."
        )
        assert error.unknown == frozenset({"MissingStep", "MissingProcess"})

    def test_invalid_stage_error_takes_the_names_as_unknown(self) -> None:
        error = InvalidStageError(unknown=frozenset({"MissingStep"}))

        assert error.unknown == frozenset({"MissingStep"})
        assert "['MissingStep']" in str(error)

    def test_the_include_keyword_is_refused(self) -> None:
        names = frozenset({"MissingStep"})
        with pytest.raises(TypeError, match="include"):
            InvalidStageError(include=names)  # type: ignore[call-arg]

    def test_the_unknown_names_are_required(self) -> None:
        with pytest.raises(TypeError, match="unknown"):
            InvalidStageError()  # type: ignore[call-arg]

    def test_invalid_stage_error_keeps_its_unknown_names_across_pickle(self) -> None:
        error = InvalidStageError(frozenset({"MissingStep", "MissingProcess"}))
        error.add_note("selected by the run")

        restored = pickle.loads(pickle.dumps(error))

        assert type(restored) is InvalidStageError
        assert restored.unknown == error.unknown
        assert str(restored) == str(error)
        assert restored.__notes__ == ["selected by the run"]

    def test_an_invalid_stage_error_pickled_by_11_x_does_not_load(self) -> None:
        pickled_by_11_x = (
            b"\x80\x04\x95K\x00\x00\x00\x00\x00\x00\x00\x8c\x19loom.etl.compiler._filter"
            b"\x94\x8c\x11InvalidStageError\x94\x93\x94(\x8c\x0bMissingStep\x94\x91\x94"
            b"\x85\x94R\x94}\x94b."
        )

        with pytest.raises(ModuleNotFoundError, match=r"loom\.etl\.compiler\._filter"):
            pickle.loads(pickled_by_11_x)
