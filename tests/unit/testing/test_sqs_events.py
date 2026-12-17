"""``LambdaEvent.jobs(...)`` feeds the real Lambda SQS handler what ``SQSServiceFixture`` sends."""

from __future__ import annotations

import json
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from loom.composition import AppConfig
from loom.core.config import ConfigContext
from loom.core.identity import Identity, IdentityContext
from loom.core.job.context import clear_pending_dispatches, flush_pending_dispatches
from loom.core.job.job import Job
from loom.serverless.aws.lambda_ import LambdaHandler, LambdaRuntime
from loom.testing import TEST_QUEUE, LambdaEvent
from tests.helpers.aws import REGION
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.composition import composition_project
from tests.helpers.delegation import acting_as
from tests.helpers.jobs import SQSClient, sqs_service
from tests.helpers.package_writer import ScanPackage
from tests.helpers.sqs import FakeSqs

pytestmark = pytest.mark.timeout(30)

_SEEN: list[tuple[str, str]] = []
_ALICE = Identity(subject="alice", roles=("buyer",), mechanism="jwt")


class MarkJob(Job[None]):
    def execute(self, marker: str) -> None:
        _SEEN.append((marker, IdentityContext.current().effective.subject))
        if marker == "fail":
            raise ValueError("job failed")


@pytest.fixture
def seen() -> Iterator[list[tuple[str, str]]]:
    _SEEN.clear()
    yield _SEEN
    _SEEN.clear()


@pytest.fixture
def sqs() -> FakeSqs:
    return FakeSqs()


@pytest.fixture
def handler(
    tmp_path: Path, sqs: FakeSqs, monkeypatch: pytest.MonkeyPatch, scanned_package: ScanPackage
) -> Iterator[LambdaHandler]:
    project = composition_project(
        ConfigContext.from_dict(
            {
                "aws": {"region": REGION},
                "sqs": {"queues": {"jobs": TEST_QUEUE}},
                "lambda": {
                    "functions": {
                        "worker": {"trigger": {"source": "jobs", "queue": {"name": "jobs"}}}
                    }
                },
            }
        ),
        app=AppConfig(
            name="sqs-events",
            job_service="inline",
            entry="worker",
            packages=[scanned_package(MarkJob)],
        ),
        code_path=tmp_path,
        config_root=tmp_path,
    )
    adapter = LambdaRuntime(jobs=[MarkJob])
    FakeAwsIsland(client=sqs).install(monkeypatch)
    yield adapter.mount(project.compose(adapter))
    adapter.close()


def _failed(result: dict[str, Any]) -> list[str]:
    return [failure["itemIdentifier"] for failure in result["batchItemFailures"]]


def _marked(marker: str, message_id: str, **options: Any) -> dict[str, Any]:
    event = LambdaEvent.jobs(MarkJob, params={"marker": marker}, message_id=message_id, **options)
    record: dict[str, Any] = event["Records"][0]
    return record


class TestSQSEvents:
    def test_a_batch_that_succeeds_retries_nothing(
        self, handler: LambdaHandler, seen: list[tuple[str, str]]
    ) -> None:
        result = handler({"Records": [_marked("a", "1"), _marked("b", "2")]}, None)

        assert (_failed(result), seen) == ([], [("a", ""), ("b", "")])

    @pytest.mark.parametrize(
        ("group_id", "failed", "ran"),
        [(None, ["2"], ["a", "fail", "c"]), ("customer-7", ["2", "3"], ["a", "fail"])],
        ids=["standard", "fifo"],
    )
    def test_a_failed_record_is_retried_and_a_fifo_group_stops_at_it(
        self,
        handler: LambdaHandler,
        seen: list[tuple[str, str]],
        group_id: str | None,
        failed: list[str],
        ran: list[str],
    ) -> None:
        records = [
            _marked(m, str(i), group_id=group_id) for i, m in enumerate(["a", "fail", "c"], 1)
        ]

        result = handler({"Records": records}, None)

        assert (_failed(result), [marker for marker, _ in seen]) == (failed, ran)

    def test_the_identity_reaches_the_job(
        self, handler: LambdaHandler, seen: list[tuple[str, str]]
    ) -> None:
        handler({"Records": [_marked("a", "1", identity=_ALICE)]}, None)

        assert seen == [("a", "alice")]

    def test_a_raw_body_loom_cannot_read_is_abandoned_not_reported(
        self, handler: LambdaHandler, seen: list[tuple[str, str]], sqs: FakeSqs
    ) -> None:
        result = handler(LambdaEvent.sqs_record("{", message_id="poison"), None)

        assert (_failed(result), seen, sqs.batches) == ([], [], [])

    def test_the_default_queue_of_an_event_settles_through_the_test_queue_entry(
        self, handler: LambdaHandler, sqs: FakeSqs
    ) -> None:
        result = handler({"Records": [_marked("fail", "1")]}, None)

        assert (_failed(result), sqs.calls["change_message_visibility_batch"]) == (["1"], 1)

    async def test_the_body_is_the_one_sqs_job_service_sends(self) -> None:
        """All but the caller's deadline and the task id SQS dispatch adds."""
        client = SQSClient()
        service = sqs_service(client)
        deadline = time.time() + 60
        try:
            with acting_as(_ALICE, until=deadline):
                service.dispatch_after_commit(
                    MarkJob, params={"marker": "a"}, payload={"n": 1}, queue="emails"
                )
                await flush_pending_dispatches()
        finally:
            clear_pending_dispatches()

        event = LambdaEvent.jobs(MarkJob, {"n": 1}, params={"marker": "a"}, identity=_ALICE)
        expected = json.loads(event["Records"][0]["body"])
        expected["identity"]["until"] = deadline
        del expected["task_id"]
        (sent,) = [json.loads(request["MessageBody"]) for request in client.requests]
        assert sent.pop("task_id")
        assert sent == expected
