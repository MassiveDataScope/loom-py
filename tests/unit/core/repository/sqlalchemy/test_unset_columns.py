"""A field annotated ``X | UnsetType`` is stored as ``X`` through the SQLAlchemy repository."""

from __future__ import annotations

from typing import Any

import msgspec
import pytest
from sqlalchemy import text

from loom.core.command import Command
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.session_manager import SessionManager
from tests.unit.core.conftest import SessionManagerFactory

from ._doubles import _Badge


class _CreateBadge(Command, frozen=True):
    label: str
    note: str | None | msgspec.UnsetType = msgspec.UNSET


@pytest.fixture
async def session_manager(sqlite_manager_for: SessionManagerFactory) -> SessionManager:
    return await sqlite_manager_for(_Badge)


async def _stored_row(session_manager: SessionManager, badge_id: int) -> tuple[Any, ...]:
    """The row as the database holds it, bypassing the repository's decoding."""
    async with session_manager.engine.connect() as connection:
        result = await connection.execute(
            text("SELECT label, note FROM unset_badges WHERE id = :id"), {"id": badge_id}
        )
        return tuple(result.one())


class TestUnsetColumns:
    async def test_an_unset_field_left_out_on_create_is_stored_as_null(
        self, badge_repository: SQLAlchemyRepository[_Badge, int], session_manager: SessionManager
    ) -> None:
        created = await badge_repository.create(_CreateBadge(label="first"))

        assert await _stored_row(session_manager, created.id) == ("first", None)
        assert await badge_repository.get_by_id(created.id) == _Badge(
            id=created.id, label="first", note=None
        )

    async def test_an_unset_field_given_on_create_is_stored_as_its_scalar_value(
        self, badge_repository: SQLAlchemyRepository[_Badge, int], session_manager: SessionManager
    ) -> None:
        created = await badge_repository.create(_CreateBadge(label="first", note="kept"))

        assert await _stored_row(session_manager, created.id) == ("first", "kept")
        assert await badge_repository.get_by_id(created.id) == _Badge(
            id=created.id, label="first", note="kept"
        )
