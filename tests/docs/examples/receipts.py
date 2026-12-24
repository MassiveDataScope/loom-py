"""Email the receipt of an order, then archive it."""

from loom.core.command import Command
from loom.core.job import Job
from loom.core.job.service import JobService
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository import RepoFor
from loom.core.use_case import Input
from tests.docs.examples.mailing import Mailer


class Receipt(BaseModel):
    """A receipt that was sent."""

    __tablename__ = "receipts"

    order_id: str = ColumnField(length=36, primary_key=True)
    email: str = ColumnField(length=254)


class ReceiptRequested(Command, frozen=True):
    """The message both jobs read."""

    order_id: str
    email: str


class ArchiveReceipt(Job[None]):
    """Store the receipt once, however many times the message arrives."""

    __input_queue__ = "archive"

    def __init__(self, receipts: RepoFor[Receipt]) -> None:
        self._receipts = receipts

    async def execute(self, command: ReceiptRequested = Input()) -> None:
        if not await self._receipts.exists_by("order_id", command.order_id):
            await self._receipts.create(command)


class SendReceipt(Job[None]):
    """Email the receipt and send the next job."""

    __input_queue__ = "receipts"
    __output_queues__ = ("archive",)

    def __init__(self, mailer: Mailer, jobs: JobService) -> None:
        self._mailer = mailer
        self._jobs = jobs

    async def execute(self, command: ReceiptRequested = Input()) -> None:
        await self._mailer.send(
            command.email, f"Receipt of order {command.order_id}", key=command.order_id
        )
        self._jobs.dispatch_after_commit(
            ArchiveReceipt, payload={"order_id": command.order_id, "email": command.email}
        )
