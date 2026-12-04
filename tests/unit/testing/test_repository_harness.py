"""Repository construction of the SQLAlchemy integration harness."""

from __future__ import annotations

import pytest

from loom.core.model import BaseModel
from loom.core.stores.repository import CursorCodec
from loom.testing import build_repository_harness
from tests.helpers.persistence import SessionManagerAt
from tests.unit.testing._doubles import (
    AcmeBuiltHarnessNote,
    AcmeHarnessNote,
    BuiltNoteRepository,
    InMemoryNoteRepository,
)


class TestBuildRepositoryHarness:
    @pytest.mark.parametrize(
        ("model", "expected_type"),
        [
            pytest.param(AcmeHarnessNote, InMemoryNoteRepository, id="no-argument-constructor"),
            pytest.param(AcmeBuiltHarnessNote, BuiltNoteRepository, id="declared-builder"),
        ],
    )
    def test_builds_a_registered_repository_outside_the_sql_family(
        self, session_manager_at: SessionManagerAt, model: type[BaseModel], expected_type: type
    ) -> None:
        harness = build_repository_harness(
            session_manager=session_manager_at(),
            cursor_codec=CursorCodec(signing="ephemeral"),
            models={"note": model},
        )

        assert type(harness.note.repository) is expected_type
