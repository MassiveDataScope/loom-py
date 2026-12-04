"""Repository construction of the SQLAlchemy integration harness."""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext

import pytest

from loom.core.errors import InvalidType
from loom.core.model import LoomStruct
from loom.core.stores.repository import CursorCodec
from loom.testing import build_repository_harness
from tests.helpers.persistence import SessionManagerAt
from tests.unit.testing._doubles import (
    AcmeBuiltHarnessNote,
    AcmeHarnessNote,
    BuiltNoteRepository,
    InMemoryNoteRepository,
)


class LogicalNote(LoomStruct):
    id: int


class TestBuildRepositoryHarness:
    @pytest.mark.parametrize(
        ("model", "expected_type", "expectation"),
        [
            pytest.param(
                AcmeHarnessNote, InMemoryNoteRepository, nullcontext(), id="no-argument-constructor"
            ),
            pytest.param(
                AcmeBuiltHarnessNote, BuiltNoteRepository, nullcontext(), id="declared-builder"
            ),
            pytest.param(
                LogicalNote,
                None,
                pytest.raises(
                    InvalidType,
                    match="^SQLAlchemyRepository cannot serve non-persistible type LogicalNote$",
                ),
                id="non-persistible-default",
            ),
        ],
    )
    def test_selects_a_builder_for_the_model(
        self,
        session_manager_at: SessionManagerAt,
        ephemeral_cursor_codec: CursorCodec,
        model: type[LoomStruct],
        expected_type: type | None,
        expectation: AbstractContextManager[object],
    ) -> None:
        with expectation:
            harness = build_repository_harness(
                session_manager=session_manager_at(),
                cursor_codec=ephemeral_cursor_codec,
                models={"note": model},
            )

            assert type(harness.note.repository) is expected_type
