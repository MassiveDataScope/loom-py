"""Invoices with an encrypted account number, and the repository that re-seals them."""

from typing import Any

from sqlalchemy import select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.model import BaseModel, ColumnField, EncryptedField
from loom.core.stores.repository import repository_for
from loom.rest.model import RestInterface
from loom.stores.sqlalchemy import SQLAlchemyRepository, with_session_scope


class Invoice(BaseModel):
    """An invoice whose account number and notes are stored encrypted."""

    __tablename__ = "invoices"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    number: str = ColumnField(length=20)
    iban: str = EncryptedField()
    notes: str | None = EncryptedField(default=None)


class InvoiceInterface(RestInterface[Invoice]):
    """The HTTP routes of the ``api`` service."""

    prefix = "/invoices"
    auto = True
    include = ("get",)


@repository_for(Invoice)
class InvoiceRepository(SQLAlchemyRepository[Invoice, int]):
    """Adds the rewrite of stored invoices under the current encryption key."""

    async def reseal(self, batch_size: int) -> None:
        """Rewrite every invoice the caller can see, *batch_size* at a time.

        Called outside a use case or job, each batch is a transaction of its own.
        """
        after = await self.reseal_batch(None, batch_size)
        while after is not None:
            after = await self.reseal_batch(after, batch_size)

    @with_session_scope(write=True)
    async def reseal_batch(
        self, session: AsyncSession, after: tuple[Any, ...] | None, batch_size: int
    ) -> tuple[Any, ...] | None:
        """Rewrite, under the current key, the invoices that follow the key *after*.

        On Postgres, each row stays locked from its read to the end of the
        transaction, so no concurrent change is overwritten. SQLite takes no
        row lock.

        Args:
            session: Injected by the decorator; callers do not pass it.
            after: Primary key of the last invoice already rewritten, ``None``
                to start from the first.
            batch_size: Most rows to rewrite.

        Returns:
            The primary key of the last invoice rewritten, or ``None`` when no
            invoice follows *after*.
        """
        invoices = self.session_manager.metadata.tables[self.model.__tablename__]
        key = tuple(invoices.primary_key.columns)
        batch = (
            select(*key, invoices.c.iban, invoices.c.notes)
            .order_by(*key)
            .limit(batch_size)
            .with_for_update()
        )
        if after is not None:
            batch = batch.where(tuple_(*key) > after)
        rows = (await session.execute(batch)).all()
        for row in rows:
            values = tuple(row[: len(key)])
            obj_id = values if len(key) > 1 else values[0]
            await self.update(obj_id, {"iban": row.iban, "notes": row.notes})
        return tuple(rows[-1][: len(key)]) if rows else None
