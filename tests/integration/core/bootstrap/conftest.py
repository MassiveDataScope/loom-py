"""SQLite repository module for bootstrap integration tests."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from pathlib import Path

import pytest

from loom.core.di.container import LoomContainer
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy import SQLAlchemyRepositoryBuilder
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_metadata, reset_registry
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.helpers.persistence import open_session_manager_at
from tests.integration.fake_repo.product.model import PRODUCT_MODELS, Product


@pytest.fixture
async def sa_env(
    tmp_path: Path, ephemeral_cursor_codec: CursorCodec
) -> AsyncIterator[tuple[SessionManager, Callable[[LoomContainer], None]]]:
    """Yield a (session_manager, repo_module) for SQLite in-memory tests."""
    reset_registry()
    compile_all(*PRODUCT_MODELS)
    db_path = tmp_path / "bootstrap_test.sqlite"
    database_url = f"sqlite+aiosqlite:///{db_path}"

    manager = open_session_manager_at(database_url)
    async with manager.engine.begin() as conn:
        await conn.run_sync(get_metadata().create_all)

    repo_module = make(
        SQLAlchemyRepositoryBuilder, session_manager=manager, cursor_codec=ephemeral_cursor_codec
    ).registration_module((Product,), repository_type=SQLAlchemyRepository)

    try:
        yield manager, repo_module
    finally:
        async with manager.engine.begin() as conn:
            await conn.run_sync(get_metadata().drop_all)
        await manager.close()
        reset_registry()
        if db_path.exists():
            db_path.unlink()
