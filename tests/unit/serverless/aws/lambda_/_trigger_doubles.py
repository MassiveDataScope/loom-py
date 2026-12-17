"""Jobs and observations shared by the event-trigger tests and fixtures."""

from collections.abc import Callable
from enum import StrEnum
from typing import Any

from loom.core.command import Command
from loom.core.errors import CodedError
from loom.core.identity import Identity, IdentityContext
from loom.core.job.job import Job
from loom.core.job.outcome import JobPostponement
from loom.core.observability.event import LifecycleEvent
from loom.core.use_case import Input
from loom.serverless.aws.lambda_ import S3Object
from tests.helpers.aws import ACCOUNT

EVENT_FUNCTION = "invoices_in"
EVENTS_ARN = f"arn:aws:sqs:eu-west-1:{ACCOUNT}:events"


class Invoice(Command, frozen=True, kw_only=True):
    number: str
    note: str = ""


class FinalJobCode(StrEnum):
    FINAL = "final"


class FinalJobError(CodedError):
    is_retryable = False


_RAN: list[tuple[Any, Identity]] = []


class ImportInvoice(Job[None]):
    def execute(self, invoice: Invoice = Input()) -> None:
        _RAN.append((invoice, IdentityContext.current().effective))
        if invoice.number == "fail":
            raise ValueError("job failed")
        if invoice.number == "wait":
            raise JobPostponement("tenant warming up", 30)
        if invoice.number == "final":
            raise FinalJobError("job failed finally", code=FinalJobCode.FINAL)


class ImportObject(Job[None]):
    def execute(self, found: S3Object = Input()) -> None:
        _RAN.append((found, IdentityContext.current().effective))
        if found.key.startswith("fail"):
            raise ValueError("job failed")


class EventObserver:
    def __init__(self) -> None:
        self.events: list[LifecycleEvent] = []

    def on_event(self, event: LifecycleEvent) -> None:
        self.events.append(event)


Serve = Callable[..., Any]
