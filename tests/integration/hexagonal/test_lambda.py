"""Acme shipping on the Lambda ``jobs`` function, and both Lambda functions kept warm (H1).

The ``jobs`` function runs ``TrackShipmentJob`` from an SQS record carrying
the enqueuer's identity. A job refused for its caller is not retryable,
so the function discards its record (the queue says ``abandoned: discard``)
and logs it as abandoned: that log is where the refusal surfaces. An
envelope that does not decode is abandoned the same way.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.core.identity import Identity, IdentityContext
from loom.core.job.event import JobEvent
from loom.serverless.aws.lambda_ import LambdaHandler
from loom.testing import LambdaEvent, LambdaTestClient
from tests.integration.hexagonal.adapters import ANA, BO, AcmeKeys
from tests.integration.hexagonal.conftest import (
    BAD_IDENTITIES,
    CALLERS,
    SHIPMENT,
    Compose,
    Seen,
)

CONSUMED = {"batchItemFailures": []}


FAILED_FINALLY = JobEvent.DELIVERY_ABANDONED


class TestTheJobsFunction:
    @CALLERS
    def test_runs_the_job_through_adapters_acting_as_the_enqueuer(
        self, lambda_worker: LambdaHandler, seen: Seen, caller: Identity
    ) -> None:
        assert lambda_worker(SHIPMENT.job_event(caller), None) == CONSUMED
        assert seen.calls == SHIPMENT.acted_as(caller)

    def test_a_record_without_a_caller_fails_finally_before_reaching_an_adapter(
        self,
        lambda_worker: LambdaHandler,
        seen: Seen,
        lambda_failures: Callable[[], list[tuple[str, str]]],
    ) -> None:
        assert lambda_worker(SHIPMENT.job_event(None), None) == CONSUMED
        assert lambda_failures() == [(FAILED_FINALLY, "Unauthenticated")]
        assert seen.calls == []

    @pytest.mark.parametrize(
        ("bad", "failure"),
        [
            pytest.param("empty-subject", "Unauthenticated", id="empty-subject"),
            pytest.param("not-a-mapping", "MalformedJobMessage", id="not-a-mapping"),
            pytest.param("subject-not-a-string", "Unauthenticated", id="subject-not-a-string"),
            pytest.param("expired", "DelegationExpired", id="expired"),
            pytest.param("unreadable-until", "DelegationExpired", id="unreadable-until"),
        ],
    )
    def test_a_record_naming_no_valid_caller_fails_before_reaching_an_adapter(
        self,
        lambda_worker: LambdaHandler,
        seen: Seen,
        lambda_failures: Callable[[], list[tuple[str, str]]],
        bad: str,
        failure: str,
    ) -> None:
        event = LambdaEvent.sqs_record(SHIPMENT.job_body(BAD_IDENTITIES[bad]))

        assert lambda_worker(event, None) == CONSUMED
        assert lambda_failures() == [(FAILED_FINALLY, failure)]
        assert seen.calls == []


class TestWarmInvocations:
    def test_the_http_function_keeps_no_caller_between_invocations(
        self, compose: Compose, seen: Seen
    ) -> None:
        with LambdaTestClient(compose("lambda-http")[1]) as client:
            ana = client.get(SHIPMENT.path, headers=AcmeKeys.key_of(ANA))
            nobody = client.get(SHIPMENT.path)
            bo = client.get(SHIPMENT.path, headers=AcmeKeys.key_of(BO))

        assert (ana.json(), nobody.status_code, bo.json()) == (
            SHIPMENT.report_for(ANA),
            401,
            SHIPMENT.report_for(BO),
        )
        assert seen.calls == SHIPMENT.acted_as(ANA, BO)
        assert IdentityContext.current().caller is None

    def test_the_jobs_function_keeps_no_caller_between_invocations(
        self,
        lambda_worker: LambdaHandler,
        seen: Seen,
        lambda_failures: Callable[[], list[tuple[str, str]]],
    ) -> None:
        replies = [lambda_worker(SHIPMENT.job_event(caller), None) for caller in (ANA, None, BO)]

        assert replies == [CONSUMED] * 3
        assert lambda_failures() == [(FAILED_FINALLY, "Unauthenticated")]
        assert seen.calls == SHIPMENT.acted_as(ANA, BO)
        assert IdentityContext.current().caller is None
