"""The SQLite pytest plugin leaves other dialects alone."""

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import create_async_engine


class TestOtherDialects:
    async def test_a_postgres_transaction_sends_no_explicit_begin(self, pg_admin_uri: str) -> None:
        statements: list[str] = []
        engine = create_async_engine(pg_admin_uri)
        event.listen(
            engine.sync_engine,
            "before_cursor_execute",
            lambda _conn, _cursor, statement, *_: statements.append(statement),
        )
        try:
            async with engine.begin() as connection:
                await connection.execute(text("SELECT 1"))
        finally:
            await engine.dispose()

        assert "BEGIN" not in statements
