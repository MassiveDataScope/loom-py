from __future__ import annotations

import pytest

from loom.core.stores.repository import CursorCodec, FilterParams, PageParams, QuerySpec, SortSpec
from loom.stores.sqlalchemy.query_compiler.compiler import QuerySpecCompiler
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.unit.core.conftest import SessionManagerFactory

from ._doubles import _OffsetRow


@pytest.fixture
async def session_manager(sqlite_manager_for: SessionManagerFactory) -> SessionManager:
    return await sqlite_manager_for(_OffsetRow)


class TestPagePastTheEnd:
    async def test_list_paginated_reports_the_filtered_total(
        self, offset_repository: SQLAlchemyRepository[_OffsetRow, int]
    ) -> None:
        result = await offset_repository.list_paginated(
            make(PageParams, page=9, limit=2), FilterParams(filters={"rank": 3})
        )

        assert (result.items, result.total_count, result.has_next) == ((), 2, False)


class TestOffsetOrdering:
    def test_offset_statement_orders_by_id_last(self, ephemeral_cursor_codec: CursorCodec) -> None:
        """The id tie-breaker is pinned on the statement: sqlite's scan order hides its absence."""
        compile_all(_OffsetRow)
        sa_model = get_compiled(_OffsetRow)
        assert sa_model is not None
        compiler = QuerySpecCompiler(
            sa_model,
            sa_model.id,
            frozenset(),
            backend="sqlalchemy",
            model=_OffsetRow,
            cursor_codec=ephemeral_cursor_codec,
            scope="",
            columns={},
        )

        sql = str(
            compiler.compile_offset(make(QuerySpec, sort=(SortSpec("rank", "DESC"),), limit=2))
        )

        assert sql.split("ORDER BY", 1)[1].split("LIMIT")[0].strip() == (
            "offset_rows.rank DESC, offset_rows.id"
        )
