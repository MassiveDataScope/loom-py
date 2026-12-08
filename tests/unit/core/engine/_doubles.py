"""Models and doubles for this test package."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, cast

from loom.core.command import Command
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.repository import RepoFor
from loom.core.stores.uow.coordinator import InvocationOutcome, OrderedCommits
from loom.core.stores.uow.scope import InvocationScope
from loom.core.use_case import UseCase
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory

AUDIT = StoreKey("audit")


class _Order(BaseModel):
    __tablename__ = "frame_orders"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    ref: str = ColumnField(length=16)


class _AuditEntry(BaseModel):
    __tablename__ = "frame_audit_entries"
    __store__ = "audit"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    note: str = ColumnField(length=16)


class _NewEntry(Command, frozen=True):
    note: str


Orders = SQLAlchemyRepository[_Order, int]


Entries = SQLAlchemyRepository[_AuditEntry, int]


@dataclass
class _Stores:
    """Two SQLite stores, a repository on each, and the statements sent to audit."""

    default: SessionManager
    audit: SessionManager
    orders: Orders
    entries: Entries
    audit_statements: list[str] = field(default_factory=list)

    def coordinator(self) -> OrderedCommits:
        return OrderedCommits(
            {
                DEFAULT_STORE: SQLAlchemyUnitOfWorkFactory(self.default),
                AUDIT: SQLAlchemyUnitOfWorkFactory(self.audit),
            }
        )

    async def run(self, use_case: UseCase[Any, Any]) -> InvocationOutcome:
        """Execute ``use_case`` in an invocation of both stores and end it."""
        async with InvocationScope.open(self.coordinator()) as scope:
            await UseCaseExecutor(UseCaseCompiler()).execute(use_case)
            return await scope.coordinator.finish(scope, None)

    @property
    def order_port(self) -> RepoFor[_Order]:
        """The orders repository as a use case injects it."""
        return cast("RepoFor[_Order]", self.orders)

    @property
    def entry_port(self) -> RepoFor[_AuditEntry]:
        """The audit repository as a use case injects it."""
        return cast("RepoFor[_AuditEntry]", self.entries)

    def audit_writes(self) -> list[str]:
        return [s for s in self.audit_statements if not s.lstrip().upper().startswith("SELECT")]
