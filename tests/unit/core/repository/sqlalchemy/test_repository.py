from __future__ import annotations

from typing import Any, cast

import msgspec
import pytest

from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository, with_session_scope
from loom.stores.sqlalchemy.schema import get_compiled
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from tests.unit.core.conftest import SessionManagerFactory

from ...conftest import RecordingSession
from ..contract._doubles import CheckedRecord


class TestWithSessionScopeDecorator:
    @pytest.mark.asyncio
    async def test_decorator_opens_scoped_session_and_commits(
        self,
        mock_session_manager: Any,
        session_double: RecordingSession,
        dummy_model: type,
        ephemeral_cursor_codec: CursorCodec,
    ) -> None:
        class _CustomRepo(SQLAlchemyRepository[msgspec.Struct, int]):
            @with_session_scope(write=True)
            async def custom_operation(self, session: Any, value: int) -> int:
                await session.flush()
                return value + 1

        repo = _CustomRepo(
            session_manager=cast(SessionManager, mock_session_manager),
            model=dummy_model,
            cursor_codec=ephemeral_cursor_codec,
        )

        result = await repo.custom_operation(41)

        assert result == 42
        assert session_double.calls == ["flush", "flush", "commit", "close"]


class TestWriteReadback:
    async def test_returned_row_is_validated_in_the_joined_session(
        self, sqlite_manager_for: SessionManagerFactory, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        manager = await sqlite_manager_for(CheckedRecord)
        repository = SQLAlchemyRepository(
            manager, CheckedRecord, cursor_codec=ephemeral_cursor_codec
        )
        await repository.create({"id": 1, "quantity": 1})
        mapped = get_compiled(CheckedRecord, metadata=manager.metadata)
        with pytest.raises(ValueError, match="quantity must be non-negative"):
            async with SQLAlchemyUnitOfWork(manager):
                held = await manager.active_session.get(mapped, 1)
                assert held is not None
                await repository.update(1, {"quantity": -1})
        assert (await repository.get_by_id(1)).quantity == 1
