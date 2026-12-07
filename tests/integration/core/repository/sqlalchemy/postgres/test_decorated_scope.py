from __future__ import annotations

import asyncio
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.cache import CachedRepository
from loom.core.errors import InvalidUse, UndeclaredStoreWrite
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.session_manager import SessionManager

from ._doubles import AcmeBulkSku, DecoratedRepository, RejectedWrite, SessionProbe

pytestmark = pytest.mark.integration


class TestDecoratedScope:
    async def test_nested_write_in_read_only_method_is_refused(
        self, decorated_repository: DecoratedRepository, statements: list[str]
    ) -> None:
        with pytest.raises(UndeclaredStoreWrite, match="the enclosing execution is read-only"):
            await decorated_repository.write_from_read()

        assert statements == []
        assert await decorated_repository.get_by_id(1) is None

    async def test_rollback_covers_repositories_of_the_same_store(
        self,
        decorated_repository: DecoratedRepository,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        session_probe: SessionProbe,
    ) -> None:
        async with asyncio.timeout(3):
            with pytest.raises(RejectedWrite, match="outer write rejected"):
                await decorated_repository.write_across_repositories(skus)

        assert len(session_probe.sessions) == 1
        assert session_probe.sessions == session_probe.closed
        assert await skus.count() == 0

    async def test_manual_unit_of_work_joins_the_method(
        self, decorated_repository: DecoratedRepository, session_probe: SessionProbe
    ) -> None:
        await decorated_repository.write_in_unit_of_work()

        assert len(session_probe.sessions) == 1
        assert (await decorated_repository.get_by_id(1)).code == "joined"

    async def test_child_task_is_refused_before_any_statement(
        self,
        decorated_repository: DecoratedRepository,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        statements: list[str],
    ) -> None:
        error = await decorated_repository.fan_out(skus)

        assert "task other than the one that owns it" in str(error)
        assert statements == []

    async def test_cache_invalidation_follows_commit(
        self,
        decorated_repository: DecoratedRepository,
        cached_skus: CachedRepository[AcmeBulkSku, Any, Any, int],
        statements: list[str],
    ) -> None:
        await decorated_repository.write_cached(cached_skus)

        assert statements[-2:] == ["COMMIT", "cache"]

    async def test_rollback_discards_cache_invalidation(
        self,
        decorated_repository: DecoratedRepository,
        cached_skus: CachedRepository[AcmeBulkSku, Any, Any, int],
        statements: list[str],
    ) -> None:
        with pytest.raises(RejectedWrite, match="outer write rejected"):
            await decorated_repository.reject_cached(cached_skus)

        assert "cache" not in statements
        assert await decorated_repository.get_by_id(1) is None

    async def test_explicit_session_delivers_invalidation_on_caller_commit(
        self,
        decorated_repository: DecoratedRepository,
        cached_skus: CachedRepository[AcmeBulkSku, Any, Any, int],
        bulk_manager: SessionManager,
        statements: list[str],
    ) -> None:
        async with bulk_manager.session() as caller:
            await decorated_repository.write_cached(cached_skus, session=caller)
            assert "cache" not in statements
            await caller.commit()

        assert statements[-2:] == ["COMMIT", "cache"]

    async def test_explicit_session_rollback_discards_invalidation(
        self,
        decorated_repository: DecoratedRepository,
        cached_skus: CachedRepository[AcmeBulkSku, Any, Any, int],
        bulk_manager: SessionManager,
        statements: list[str],
    ) -> None:
        async with bulk_manager.session() as caller:
            await decorated_repository.write_cached(cached_skus, session=caller)
            await caller.rollback()

        assert "cache" not in statements
        assert await decorated_repository.get_by_id(1) is None

    async def test_explicit_session_can_commit_after_catching_a_method_error(
        self,
        decorated_repository: DecoratedRepository,
        cached_skus: CachedRepository[AcmeBulkSku, Any, Any, int],
        bulk_manager: SessionManager,
        statements: list[str],
    ) -> None:
        async with bulk_manager.session() as caller:
            with pytest.raises(RejectedWrite, match="outer write rejected"):
                await decorated_repository.reject_cached(cached_skus, session=caller)
            assert "cache" not in statements
            await caller.commit()

        assert statements[-2:] == ["COMMIT", "cache"]

    async def test_a_session_that_cannot_commit_its_connection_is_refused_before_write(
        self,
        decorated_repository: DecoratedRepository,
        cached_skus: CachedRepository[AcmeBulkSku, Any, Any, int],
        bulk_manager: SessionManager,
        statements: list[str],
    ) -> None:
        async with (
            bulk_manager.engine.connect() as connection,
            connection.begin(),
            AsyncSession(bind=connection) as caller,
        ):
            with pytest.raises(
                InvalidUse, match="caller session must own its connection transaction"
            ):
                await decorated_repository.write_cached(cached_skus, session=caller)

        assert statements == ["BEGIN", "COMMIT"]
