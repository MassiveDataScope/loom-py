from __future__ import annotations

import os
import secrets
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine


@pytest.fixture
def admin_url() -> str:
    url = os.environ.get("LOOM_PG_IT_URI")
    if not url:
        pytest.skip("set LOOM_PG_IT_URI to the URL of a Postgres superuser")
    return url


@pytest.fixture
async def admin(admin_url: str) -> AsyncIterator[AsyncConnection]:
    engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    async with engine.connect() as connection:
        yield connection
    await engine.dispose()


@pytest.fixture
async def foreign_role(admin: AsyncConnection) -> AsyncIterator[str]:
    """A role that existed before the run."""
    role = f"reader_{secrets.token_hex(4)}"
    await admin.execute(text(f'CREATE ROLE "{role}"'))
    yield role
    await admin.execute(text(f'DROP ROLE IF EXISTS "{role}"'))
