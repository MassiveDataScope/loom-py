"""Fixtures for SQS queue operations."""

from collections.abc import Callable
from functools import partial

import pytest

from loom.core.job.policy import Countdown
from loom.jobs.aws.queue import BatchResult, OutgoingMessage, SQSQueue, SQSRecord
from loom.testing import make

BatchOperations = Callable[[SQSQueue, list[SQSRecord]], dict[str, Callable[[], BatchResult]]]


@pytest.fixture
def batch_operations() -> BatchOperations:
    """Return a factory for deferred batch operations keyed by client operation."""

    def operations(
        queue: SQSQueue, records: list[SQSRecord]
    ) -> dict[str, Callable[[], BatchResult]]:
        delay = make(Countdown, seconds=3)
        pairs = [(record, delay) for record in records]
        return {
            "send_message_batch": partial(
                queue.send_batch,
                [make(OutgoingMessage, id=record.message_id, body="b") for record in records],
            ),
            "change_message_visibility_batch": partial(queue.change_visibility_batch, pairs),
            "postpone": partial(queue.postpone_batch, pairs),
            "abandon": partial(queue.abandon_batch, [(record, "no") for record in records]),
        }

    return operations
