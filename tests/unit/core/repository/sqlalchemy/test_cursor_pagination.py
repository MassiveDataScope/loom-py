from __future__ import annotations

from datetime import datetime, time, timedelta, timezone
from enum import Enum
from uuid import UUID

import pytest

from loom.core.command import Command
from loom.core.errors import BoundaryValidationError, UnsupportedQuery
from loom.core.errors.codes import ErrorCode
from loom.core.model import BaseModel, ColumnFieldSpec, DateTime, String
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.repository import (
    Cursor,
    CursorCodec,
    CursorResult,
    PaginationMode,
    QuerySpec,
    SortSpec,
)
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.unit.core.conftest import SessionManagerFactory


class _Row(BaseModel):
    __tablename__ = "cursor_rows"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    rank: int = ColumnFieldSpec.column()
    label: str = ColumnFieldSpec.column(length=16)


class _CreateRow(Command, frozen=True):
    rank: int
    label: str


class _Reading(BaseModel):
    __tablename__ = "cursor_naive_readings"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    taken_at: datetime = ColumnFieldSpec.column(DateTime(tz=False))


class _CreateReading(Command, frozen=True):
    taken_at: datetime


class _Shade(Enum):
    DARK = "dark"
    LIGHT = "light"
    PALE = "pale"


class _Swatch(BaseModel):
    __tablename__ = "cursor_swatches"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    shade: _Shade = ColumnFieldSpec.column(String(8))


class _CreateSwatch(Command, frozen=True):
    shade: _Shade


class _Rated(BaseModel):
    __tablename__ = "cursor_rated_rows"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    score: int | None = ColumnFieldSpec.column(nullable=True, default=None)
    payload: bytes = ColumnFieldSpec.column()
    tags: list[str] = ColumnFieldSpec.column()


_CODEC = CursorCodec(signing="ephemeral")


# Duplicate (rank, label) pairs straddle page boundaries at limit=2, so only the id
# tie-breaker keeps the walk exact.
_SEED = [
    (3, "b"),
    (3, "a"),
    (3, "a"),
    (1, "a"),
    (2, "b"),
    (2, "a"),
    (3, "a"),
    (2, "a"),
]


@pytest.fixture
async def session_manager(sqlite_manager_for: SessionManagerFactory) -> SessionManager:
    compile_all(_Reading)
    return await sqlite_manager_for(_Row)


@pytest.fixture
async def repository(session_manager: SessionManager) -> SQLAlchemyRepository[_Row, int]:
    repo: SQLAlchemyRepository[_Row, int] = SQLAlchemyRepository(
        session_manager=session_manager, model=_Row, cursor_codec=_CODEC
    )
    await repo.create_many([_CreateRow(rank=rank, label=label) for rank, label in _SEED])
    return repo


class TestRejectedTokens:
    @staticmethod
    def _query(token: str | None = None) -> QuerySpec:
        return make(
            QuerySpec,
            sort=(SortSpec(field="rank", direction="DESC"),),
            pagination=PaginationMode.CURSOR,
            limit=3,
            cursor=token,
        )

    def _token(self, cursor: Cursor) -> str:
        return _CODEC.encode(cursor, model=f"{_Row.__module__}._Row", query=self._query(), scope="")

    async def test_token_from_another_backend(
        self, repository: SQLAlchemyRepository[_Row, int]
    ) -> None:
        query = self._query(self._token(Cursor(backend="dynamodb", keys=(3,), tie_breaker=1)))

        with pytest.raises(UnsupportedQuery) as excinfo:
            await repository.list_with_query(query)

        assert excinfo.value.backend == "sqlalchemy"
        assert excinfo.value.model == "_Row"

    async def test_token_issued_for_a_different_sort(
        self, repository: SQLAlchemyRepository[_Row, int]
    ) -> None:
        token = self._token(Cursor(backend="sqlalchemy", keys=(3, "a"), tie_breaker=1))

        with pytest.raises(UnsupportedQuery) as excinfo:
            await repository.list_with_query(self._query(token))

        assert "sort" in excinfo.value.reason

    async def test_token_signed_by_another_process(
        self, repository: SQLAlchemyRepository[_Row, int]
    ) -> None:
        other = CursorCodec(signing="ephemeral")
        token = other.encode(
            Cursor(backend="sqlalchemy", keys=(3,), tie_breaker=1),
            model=f"{_Row.__module__}._Row",
            query=self._query(),
            scope="",
        )

        with pytest.raises(UnsupportedQuery):
            await repository.list_with_query(self._query(token))


class TestNaiveDateTimeSort:
    """A ``DateTime(tz=False)`` sort key walks every page: tokens carry UTC, columns stay naive."""

    async def test_every_row_is_visited_once_in_order(
        self, session_manager: SessionManager
    ) -> None:
        repository: SQLAlchemyRepository[_Reading, int] = SQLAlchemyRepository(
            session_manager=session_manager, model=_Reading, cursor_codec=_CODEC
        )
        start = datetime(2026, 9, 6, 12, 0)
        stamps = [start + timedelta(minutes=minutes) for minutes in (5, 1, 3, 1, 4, 2)]
        await repository.create_many([_CreateReading(taken_at=stamp) for stamp in stamps])

        seen: list[datetime] = []
        cursor: str | None = None
        while True:
            query = make(
                QuerySpec,
                sort=(SortSpec(field="taken_at"),),
                pagination=PaginationMode.CURSOR,
                limit=2,
                cursor=cursor,
            )
            page = await repository.list_with_query(query)
            assert isinstance(page, CursorResult)
            seen.extend(item.taken_at for item in page.items)
            if page.next_cursor is None:
                break
            cursor = page.next_cursor

        assert seen == sorted(stamps)
        assert all(stamp.tzinfo is None for stamp in seen)


class TestSortFieldsACursorCannotCarry:
    """Refused before the query runs, instead of a first page whose token no page accepts."""

    @pytest.mark.parametrize(
        "field",
        ["score", "payload", "tags", "rank.value", "missing"],
        ids=["nullable", "bytes", "json", "dotted", "unknown"],
    )
    async def test_the_first_page_is_refused_naming_the_field(
        self, session_manager: SessionManager, field: str
    ) -> None:
        compile_all(_Rated)
        repo: SQLAlchemyRepository[_Rated, int] = SQLAlchemyRepository(
            session_manager=session_manager, model=_Rated, cursor_codec=_CODEC
        )
        query = make(QuerySpec, sort=(SortSpec(field),), pagination=PaginationMode.CURSOR, limit=2)

        with pytest.raises(UnsupportedQuery) as excinfo:
            await repo.list_with_query(query)

        assert f"cannot order by {field!r}" in excinfo.value.reason

    async def test_an_empty_cursor_is_refused_like_any_invalid_token(
        self, repository: SQLAlchemyRepository[_Row, int]
    ) -> None:
        query = make(
            QuerySpec,
            sort=(SortSpec("rank"),),
            pagination=PaginationMode.CURSOR,
            limit=2,
            cursor="",
        )

        with pytest.raises(UnsupportedQuery) as excinfo:
            await repository.list_with_query(query)

        assert excinfo.value.reason == "cursor token is not valid"


class _Shift(BaseModel):
    __tablename__ = "cursor_shifts"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    starts_at: time = ColumnFieldSpec.column()


class _Ticket(BaseModel):
    __tablename__ = "cursor_uuid_tickets"

    id: UUID = ColumnFieldSpec.column(primary_key=True)
    rank: int = ColumnFieldSpec.column()


class _CreateTicket(Command, frozen=True):
    id: UUID
    rank: int


class TestCursorKeys:
    async def test_a_plain_enum_sort_walks_every_page(
        self, session_manager: SessionManager
    ) -> None:
        """The decoded key is the enum member; the predicate binds what the column stores."""
        compile_all(_Swatch)
        compiled = get_compiled(_Swatch)
        assert compiled is not None
        async with session_manager.engine.begin() as connection:
            await connection.run_sync(compiled.metadata.create_all)
        repo: SQLAlchemyRepository[_Swatch, int] = SQLAlchemyRepository(
            session_manager=session_manager, model=_Swatch, cursor_codec=_CODEC
        )
        await repo.create_many([_CreateSwatch(shade=shade) for shade in _Shade])
        query = make(
            QuerySpec, sort=(SortSpec("shade"),), pagination=PaginationMode.CURSOR, limit=2
        )

        first = await repo.list_with_query(query)
        assert isinstance(first, CursorResult)
        second = await repo.list_with_query(
            make(
                QuerySpec,
                sort=query.sort,
                pagination=query.pagination,
                limit=2,
                cursor=first.next_cursor,
            )
        )

        assert isinstance(second, CursorResult)
        walked = [item.shade for item in (*first.items, *second.items)]
        assert walked == sorted(_Shade, key=lambda shade: shade.value)

    async def test_a_forged_aware_time_for_a_naive_time_column_is_refused(
        self,
        session_manager: SessionManager,
    ) -> None:
        """A position is compared as a filter value is, offset rule included."""
        compile_all(_Shift)
        compiled = get_compiled(_Shift)
        assert compiled is not None
        async with session_manager.engine.begin() as connection:
            await connection.run_sync(compiled.metadata.create_all)
        unsigned = CursorCodec(signing="unsigned")
        repo: SQLAlchemyRepository[_Shift, int] = SQLAlchemyRepository(
            session_manager=session_manager, model=_Shift, cursor_codec=unsigned
        )
        query = make(
            QuerySpec, sort=(SortSpec("starts_at"),), pagination=PaginationMode.CURSOR, limit=2
        )
        aware = time(9, 30, tzinfo=timezone(timedelta(hours=2)))
        token = unsigned.encode(
            Cursor(backend="sqlalchemy", keys=(aware,), tie_breaker=1),
            model=_Shift,
            query=query,
            scope="",
        )
        forged = make(
            QuerySpec, sort=query.sort, pagination=query.pagination, limit=2, cursor=token
        )

        with pytest.raises(BoundaryValidationError) as excinfo:
            await repo.list_with_query(forged)

        assert excinfo.value.code == ErrorCode.QUERY_VALIDATION

    async def test_a_uuid_primary_key_breaks_ties_across_every_page(
        self,
        session_manager: SessionManager,
    ) -> None:
        """The tie-breaker is a bare ``UUID`` key, a ``Uuid`` column, on every page."""
        compile_all(_Ticket)
        compiled = get_compiled(_Ticket)
        assert compiled is not None
        async with session_manager.engine.begin() as connection:
            await connection.run_sync(compiled.metadata.create_all)
        repo: SQLAlchemyRepository[_Ticket, UUID] = SQLAlchemyRepository(
            session_manager=session_manager, model=_Ticket, cursor_codec=_CODEC
        )
        keys = [UUID(int=n) for n in (5, 2, 7, 1, 6, 3, 4)]
        await repo.create_many([_CreateTicket(id=key, rank=1) for key in keys])
        sort = (SortSpec("rank"),)

        walked: list[UUID] = []
        pages = 0
        cursor: str | None = None
        while True:
            page = await repo.list_with_query(
                make(QuerySpec, sort=sort, pagination=PaginationMode.CURSOR, limit=2, cursor=cursor)
            )
            assert isinstance(page, CursorResult)
            pages += 1
            walked.extend(item.id for item in page.items)
            if page.next_cursor is None:
                break
            cursor = page.next_cursor

        assert pages == 4
        assert walked == sorted(keys)

    async def test_a_tied_first_sort_field_pins_the_boundary_position(
        self, repository: SQLAlchemyRepository[_Row, int]
    ) -> None:
        query = make(
            QuerySpec,
            sort=(SortSpec("rank"), SortSpec("label")),
            pagination=PaginationMode.CURSOR,
            limit=2,
        )

        page = await repository.list_with_query(query)

        assert isinstance(page, CursorResult)
        assert page.next_cursor is not None
        position = _CODEC.decode(
            page.next_cursor,
            backend="sqlalchemy",
            model=_Row,
            query=query,
            scope="",
            columns=make(ModelDeclaration, model=_Row).scalar_column_annotations(),
            primary_key=("id",),
        )
        assert position == Cursor(backend="sqlalchemy", keys=(2, "a"), tie_breaker=6)
