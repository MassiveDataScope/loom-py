"""Issue the invoices of a tenant."""

from loom.core.command import Command
from loom.core.identity import Identity
from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.stores.repository import Creatable
from loom.core.use_case import Caller, Input, UseCase


class Invoice(BaseModel, RowScoped):
    """An invoice only its tenant can read or write."""

    __tablename__ = "invoices"

    tenant_id: str = ScopedField(length=36, primary_key=True, scope="tenant")
    id: int = ColumnField(primary_key=True, autoincrement=True)
    total: int = ColumnField()


class IssueInvoice(Command, frozen=True):
    """What the caller sends; the tenant is not theirs to choose."""

    total: int


class IssueInvoiceUseCase(UseCase[Invoice, Invoice, Creatable[Invoice]]):
    """Issues the invoice for the tenant of the caller."""

    async def execute(
        self, command: IssueInvoice = Input(), caller: Identity = Caller()
    ) -> Invoice:
        tenant = caller.require_attribute("tenant")
        return await self.main_repo.create({"tenant_id": tenant, "total": command.total})
