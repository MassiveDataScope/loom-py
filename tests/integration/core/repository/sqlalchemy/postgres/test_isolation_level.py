"""``stores.<name>.isolation_level`` reaches Postgres: every session runs at the declared level."""

from __future__ import annotations

import pytest
from sqlalchemy import text

from loom.core.model.redaction import Dsn
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.database import DatabaseConfig, IsolationLevel
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.sqlalchemy.session_manager import build_session_manager
from loom.testing import make

pytestmark = pytest.mark.integration


class TestIsolationLevel:
    async def test_a_session_runs_at_the_section_s_level(self, pg_admin_uri: str) -> None:
        config = make(
            DatabaseConfig, url=Dsn(pg_admin_uri), isolation_level=IsolationLevel.SERIALIZABLE
        )
        manager = build_session_manager(config, SERVER_PROFILE, database=DEFAULT_STORE)
        try:
            async with manager.session() as session:
                level = (await session.execute(text("SHOW transaction_isolation"))).scalar()
        finally:
            await manager.close()

        assert level == "serializable"
