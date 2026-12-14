"""Acme shipping on an eager Celery worker: the job reaches MCP and the agent as the enqueuer.

The worker opens the application on ``worker_init`` and closes it on
``worker_shutdown``; each task carries the identity of whoever enqueued it,
in the job envelope's wire format.
"""

from __future__ import annotations

import asyncio
import threading
from typing import Any

import pytest
from celery.signals import worker_init, worker_shutdown

from loom.core.errors import DelegationExpired, Unauthenticated
from loom.core.identity import Identity
from loom.core.identity.wire import Delegation
from tests.helpers.celery import isolated_signals
from tests.integration.hexagonal.adapters import ANA, BO
from tests.integration.hexagonal.conftest import (
    BAD_IDENTITIES,
    CALLERS,
    RENDEZVOUS_SECONDS,
    SHIPMENT,
    Seen,
)

_isolated_signals = isolated_signals(worker_init, worker_shutdown)


class TestTrackShipmentJobOnCelery:
    @CALLERS
    def test_runs_through_adapters_acting_as_the_enqueuer(
        self, task: Any, seen: Seen, caller: Identity
    ) -> None:
        result = task.apply(kwargs=SHIPMENT.enqueued_with(Delegation(caller, None).encoded()))

        assert result.get() == SHIPMENT.notice_for(caller)
        assert seen.calls == SHIPMENT.acted_as(caller)

    def test_a_task_without_a_caller_fails_closed_before_reaching_an_adapter(
        self, task: Any, seen: Seen
    ) -> None:
        result = task.apply(kwargs=SHIPMENT.enqueued_with(None))

        assert type(result.result) is Unauthenticated
        assert seen.calls == []

    @pytest.mark.parametrize(
        ("bad", "refusal"),
        [
            ("empty-subject", Unauthenticated),
            ("not-a-mapping", Unauthenticated),
            ("subject-not-a-string", Unauthenticated),
            ("expired", DelegationExpired),
            ("unreadable-until", DelegationExpired),
        ],
    )
    def test_a_task_naming_no_valid_caller_fails_closed_before_reaching_an_adapter(
        self, task: Any, seen: Seen, bad: str, refusal: type[Exception]
    ) -> None:
        result = task.apply(kwargs=SHIPMENT.enqueued_with(BAD_IDENTITIES[bad]))

        assert (result.state, type(result.result)) == ("FAILURE", refusal)
        assert seen.calls == []


class TestTasksAppliedFromTwoThreads:
    def test_never_see_each_others_caller(self, task: Any, seen: Seen) -> None:
        seen.rendezvous = asyncio.Barrier(2)
        start = threading.Barrier(2, timeout=RENDEZVOUS_SECONDS)
        notices: dict[str, str] = {}

        def apply_as(caller: Identity) -> None:
            start.wait()
            result = task.apply(kwargs=SHIPMENT.enqueued_with(Delegation(caller, None).encoded()))
            notices[caller.subject] = result.get()

        threads = [threading.Thread(target=apply_as, args=(caller,)) for caller in (ANA, BO)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(RENDEZVOUS_SECONDS)

        assert notices == {
            ANA.subject: SHIPMENT.notice_for(ANA),
            BO.subject: SHIPMENT.notice_for(BO),
        }
        assert sorted(seen.calls, key=repr) == sorted(SHIPMENT.acted_as(ANA, BO), key=repr)
