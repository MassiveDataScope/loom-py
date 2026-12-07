from __future__ import annotations

import asyncio
from contextlib import suppress
from inspect import signature
from typing import Any

import pytest

from loom.core.cache import CachedRepository
from loom.core.errors import UndeclaredStoreWrite
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork

from ._doubles import AcmeBulkSku, DecoratedRepository, RejectedWrite, SessionProbe

pytestmark = pytest.mark.integration


class TestDecoratedScope:
    async def test_unenlisted_read_keeps_the_callers_transaction(
        self,
        bulk_manager: SessionManager,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
        other_store: DecoratedRepository,
    ) -> None:
        async with SQLAlchemyUnitOfWork(bulk_manager):
            await skus.create({"id": 1, "code": "pending"})
            seen = await other_store.read_other(skus)

        assert (seen is not None, await skus.exists(1)) == (True, True)

    @pytest.mark.parametrize("cached_skus", ["cold", "warm"], ids=["cold", "warm"], indirect=True)
    async def test_unenlisted_cached_read_can_run_in_the_cache_loader(
        self,
        bulk_manager: SessionManager,
        other_store: DecoratedRepository,
        cached_skus: CachedRepository[AcmeBulkSku, Any, Any, int],
    ) -> None:
        async with SQLAlchemyUnitOfWork(bulk_manager):
            assert await cached_skus.codes() == ["existing"]

    async def test_unit_of_work_entry_cannot_escape_a_read_only_invocation(
        self,
        bulk_manager: SessionManager,
        skus: SQLAlchemyRepository[AcmeBulkSku, int],
    ) -> None:
        nested = SQLAlchemyUnitOfWork(bulk_manager)
        async with SQLAlchemyUnitOfWork(bulk_manager, read_only=True):
            with suppress(UndeclaredStoreWrite):
                async with getattr(nested, "invocation", lambda: nested)():
                    await skus.create({"id": 1, "code": "escaped"})

        assert await skus.count() == 0

    def test_signature_excludes_the_injected_session(
        self, decorated_repository: DecoratedRepository
    ) -> None:
        assert tuple(signature(decorated_repository.read_other).parameters) == ("other",)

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
