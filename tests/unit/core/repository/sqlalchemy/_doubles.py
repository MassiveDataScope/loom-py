"""Models and doubles for this test package."""

from __future__ import annotations

import itertools
from dataclasses import dataclass
from typing import Any

import msgspec
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.command import Command
from loom.core.model import BaseModel, ColumnField, ServerDefault
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.repository import CursorCodec
from loom.core.stores.uow.coordinator import ROLLBACK_TIMEOUT_S, OrderedCommits
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository, with_session_scope
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory

_token_counter = itertools.count(1)


def _next_token() -> str:
    return f"tok-{next(_token_counter)}"


class _Item(BaseModel):
    __tablename__ = "bulk_items"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    sku: str = ColumnField(length=32, unique=True)
    qty: int = ColumnField(default=0)
    note: str | None = ColumnField(nullable=True, default=None)
    token: str = ColumnField(length=32, default=_next_token)
    created_at: str = ColumnField(length=32, server_default=ServerDefault.NOW)


class _Asset(BaseModel):
    __tablename__ = "default_assets"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=32)
    fields_present: list[str] = ColumnField()
    rank: int = ColumnField()


class _OffsetRow(BaseModel):
    __tablename__ = "offset_rows"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    rank: int = ColumnField()


class _CreateRow(Command, frozen=True):
    rank: int


_RANKS = [1, 2, 2, 3, 3]


class _Row(BaseModel):
    __tablename__ = "store_session_rows"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=32, unique=True)


class _Badge(BaseModel):
    __tablename__ = "unset_badges"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    label: str | msgspec.UnsetType = msgspec.UNSET
    note: str | None | msgspec.UnsetType = msgspec.UNSET


AUDIT = StoreKey("audit")


@dataclass(frozen=True)
class _Stores:
    default: SessionManager
    audit: SessionManager

    def coordinator(self, rollback_timeout: float = ROLLBACK_TIMEOUT_S) -> OrderedCommits:
        return OrderedCommits(
            {
                DEFAULT_STORE: SQLAlchemyUnitOfWorkFactory(self.default),
                AUDIT: SQLAlchemyUnitOfWorkFactory(self.audit),
            },
            rollback_timeout=rollback_timeout,
        )


_INSERT = text("INSERT INTO store_session_rows (name) VALUES (:name)")
_COUNT = text("SELECT count(*) FROM store_session_rows")


class _AuditRows(SQLAlchemyRepository[_Row, int]):
    @classmethod
    async def over(cls, manager: SessionManager, codec: CursorCodec) -> _AuditRows:
        """Create the rows table and bind its repository to the store."""
        compile_all(_Row)
        compiled = get_compiled(_Row)
        assert compiled is not None
        async with manager.engine.begin() as connection:
            await connection.run_sync(compiled.metadata.create_all)
        return cls(manager, _Row, cursor_codec=codec)

    @with_session_scope(write=True)
    async def insert_raw(self, session: AsyncSession, name: str) -> None:
        await session.execute(_INSERT, {"name": name})

    @with_session_scope(write=False)
    async def count_raw(self, session: AsyncSession) -> int:
        result = await session.execute(_COUNT)
        return int(result.scalar_one())

    @with_session_scope(write=False)
    async def first_instance(self, session: AsyncSession) -> Any:
        """An ORM instance, used once the session is gone."""
        return (await session.execute(select(self._effective_sa_model))).scalars().first()
