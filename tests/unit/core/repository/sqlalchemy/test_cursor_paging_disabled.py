"""The disabled codec refuses a cursor page and leaves an offset page alone."""

from __future__ import annotations

import pytest

from loom.core.command import Command
from loom.core.errors import UnsupportedQuery
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository import (
    Cursor,
    CursorCodec,
    PaginationMode,
    QuerySpec,
    SortSpec,
)
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import make
from tests.unit.core.conftest import SessionManagerFactory


class _Row(BaseModel):
    __tablename__ = "cursor_disabled_rows"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    rank: int = ColumnField()


class _CreateRow(Command, frozen=True):
    rank: int


@pytest.fixture
async def repository(
    sqlite_manager_for: SessionManagerFactory,
) -> SQLAlchemyRepository[_Row, int]:
    manager = await sqlite_manager_for(_Row)
    repo: SQLAlchemyRepository[_Row, int] = SQLAlchemyRepository(
        session_manager=manager, model=_Row, cursor_codec=CursorCodec.disabled()
    )
    await repo.create_many([_CreateRow(rank=rank) for rank in (1, 2, 3)])
    return repo


class TestCursorPagingWithTheDisabledCodec:
    async def test_a_cursor_page_is_refused(
        self, repository: SQLAlchemyRepository[_Row, int]
    ) -> None:
        query = make(
            QuerySpec, pagination=PaginationMode.CURSOR, sort=(SortSpec("rank", "ASC"),), limit=2
        )

        with pytest.raises(UnsupportedQuery, match=r"cursor pagination is not enabled"):
            await repository.list_with_query(query)

    async def test_a_cursor_page_with_no_next_page_is_refused_too(
        self, repository: SQLAlchemyRepository[_Row, int]
    ) -> None:
        query = make(
            QuerySpec, pagination=PaginationMode.CURSOR, sort=(SortSpec("rank", "ASC"),), limit=10
        )

        with pytest.raises(UnsupportedQuery, match=r"cursor pagination is not enabled"):
            await repository.list_with_query(query)

    async def test_offset_paging_is_unaffected(
        self, repository: SQLAlchemyRepository[_Row, int]
    ) -> None:
        page = await repository.list_with_query(
            make(QuerySpec, sort=(SortSpec("rank", "ASC"),), limit=2)
        )

        assert [row.rank for row in page.items] == [1, 2]


class TestDisabledCodec:
    def test_it_is_one_shared_instance_that_reports_itself_disabled(self) -> None:
        assert CursorCodec.disabled() is CursorCodec.disabled()
        assert not CursorCodec.disabled().is_enabled
        assert CursorCodec.disabled().signing == "disabled"
        assert CursorCodec(signing="ephemeral").is_enabled

    def test_encode_refuses_with_the_documented_error(self) -> None:
        cursor = Cursor(backend="sqlalchemy", keys=(1,), tie_breaker=1)

        codec = CursorCodec.disabled()
        query = make(QuerySpec)
        with pytest.raises(UnsupportedQuery, match=r"cursor pagination is not enabled"):
            codec.encode(cursor, model="m", query=query, scope="")

    def test_decode_refuses_with_the_documented_error(self) -> None:
        codec = CursorCodec.disabled()
        query = make(QuerySpec)
        with pytest.raises(UnsupportedQuery, match=r"cursor pagination is not enabled"):
            codec.decode(
                "token",
                backend="sqlalchemy",
                model="m",
                query=query,
                scope="",
                columns={},
                primary_key=("id",),
            )
