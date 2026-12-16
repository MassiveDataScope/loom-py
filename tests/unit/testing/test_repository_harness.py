"""Repository construction of the SQLAlchemy integration harness."""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext

import pytest

from loom.core.errors import InvalidType
from loom.core.model import LoomStruct
from loom.core.stores.repository import CursorCodec
from loom.testing import RepositoryIntegrationHarness
from tests.helpers.persistence import SessionManagerAt
from tests.unit.testing._doubles import (
    AcmeBuiltHarnessNote,
    AcmeHarnessNote,
    BuiltNoteRepository,
    InMemoryNoteRepository,
)


class LogicalNote(LoomStruct):
    id: int


class TestRepositoryIntegrationHarness:
    @pytest.mark.parametrize(
        ("model", "expected_type", "expectation"),
        [
            pytest.param(AcmeHarnessNote, InMemoryNoteRepository, nullcontext(), id="constructor"),
            pytest.param(AcmeBuiltHarnessNote, BuiltNoteRepository, nullcontext(), id="builder"),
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
        manager = session_manager_at()

        with expectation:
            harness = RepositoryIntegrationHarness.from_models(
                session_manager=manager,
                cursor_codec=ephemeral_cursor_codec,
                models={"note": model},
            )

            assert type(harness.note.repository) is expected_type

    def test_uses_the_supplied_repository(
        self, session_manager_at: SessionManagerAt, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        repository = InMemoryNoteRepository()

        harness = RepositoryIntegrationHarness.from_models(
            session_manager=session_manager_at(),
            cursor_codec=ephemeral_cursor_codec,
            models={"note": LogicalNote},
            repositories={"note": repository},
        )

        assert harness.note.repository is repository
