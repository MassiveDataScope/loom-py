"""A field that admits ``None`` stores ``None`` through the SQLAlchemy repository."""

from __future__ import annotations

import pytest

from loom.core.command import Command
from loom.core.model import BaseModel, ColumnFieldSpec
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.session_manager import SessionManager
from tests.unit.core.conftest import SessionManagerFactory


class _Gauge(BaseModel):
    __tablename__ = "nullable_gauges"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    label: str = ColumnFieldSpec.column(length=32)
    level: int | None = None


class _CreateGauge(Command, frozen=True):
    label: str
    level: int | None = None


@pytest.fixture
async def session_manager(sqlite_manager_for: SessionManagerFactory) -> SessionManager:
    return await sqlite_manager_for(_Gauge)


class TestNullableColumns:
    async def test_an_optional_field_left_as_none_is_stored_and_read_back(
        self,
        session_manager: SessionManager,
    ) -> None:
        repo: SQLAlchemyRepository[_Gauge, int] = SQLAlchemyRepository(
            session_manager=session_manager,
            model=_Gauge,
            cursor_codec=CursorCodec(signing="ephemeral"),
        )

        created = await repo.create(_CreateGauge(label="idle"))
        stored = await repo.get_by_id(created.id)

        assert created.level is None
        assert stored is not None
        assert (stored.label, stored.level) == ("idle", None)
