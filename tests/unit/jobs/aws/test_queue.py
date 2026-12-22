"""``SQSQueue`` and ``SQSQueues``: batched sends and settlement, the dead-letter queue, config."""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext
from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.job.config import JobSettings, RetrySource
from loom.core.job.job import Job
from loom.core.job.policy import DEFAULT_RETRY, Countdown
from loom.jobs.aws.errors import SQSDispatchError, SQSQueueConfigError
from loom.jobs.aws.queue import (
    ABANDONMENT_REASON_ATTRIBUTE,
    POSTPONEMENTS_ATTRIBUTE,
    REASON_MAX_CHARS,
    AbandonedMessage,
    OutgoingMessage,
    QueueConfig,
    SQSQueue,
    SQSQueues,
    SQSRecord,
)
from loom.jobs.aws.sqs import SQSConfig
from loom.testing import make
from tests.helpers.aws import ACCOUNT, OTHER_REGION
from tests.helpers.sqs import FakeSqs, queue_url
from tests.unit.jobs.aws.conftest import BatchOperations

pytestmark = pytest.mark.timeout(10)

_SOURCE = queue_url("jobs")
_DEAD = queue_url("jobs-dlq")
_FIFO_DEAD = queue_url("jobs-dlq.fifo")
_POLICY = {
    "deadLetterTargetArn": f"arn:aws:sqs:{OTHER_REGION}:{ACCOUNT}:jobs-dlq",
    "maxReceiveCount": 4,
}
_FIFO_POLICY = {
    **_POLICY,
    "deadLetterTargetArn": f"arn:aws:sqs:{OTHER_REGION}:{ACCOUNT}:jobs-dlq.fifo",
}


class EmailJob(Job[None]):
    def execute(self) -> None:
        return None


class ReportJob(Job[None]):
    def execute(self) -> None:
        return None


def _records(count: int, **attributes: Any) -> list[SQSRecord]:
    return [
        SQSRecord(f"m{index}", f"h{index}", f"body-{index}", attributes=attributes)
        for index in range(count)
    ]


def _queue(
    client: FakeSqs,
    *,
    url: str = _SOURCE,
    abandoned: AbandonedMessage = AbandonedMessage.DEAD_LETTER,
) -> SQSQueue:
    return SQSQueue(client, "jobs", QueueConfig(url=url, abandoned=abandoned))


def _primed(
    client: FakeSqs,
    *,
    url: str = _SOURCE,
    abandoned: AbandonedMessage = AbandonedMessage.DEAD_LETTER,
) -> SQSQueue:
    queue = _queue(client, url=url, abandoned=abandoned)
    queue.read_dead_letter(client)
    return queue


class TestBatches:
    @pytest.mark.parametrize(
        "operation",
        ["send_message_batch", "change_message_visibility_batch", "postpone", "abandon"],
        ids=["send", "visibility", "postpone", "abandon"],
    )
    def test_25_entries_go_in_three_calls_of_at_most_ten(
        self, operation: str, batch_operations: BatchOperations
    ) -> None:
        client = FakeSqs({_SOURCE: _POLICY})
        result = batch_operations(_primed(client), _records(25))[operation]()

        assert [len(entries) for _, _, entries in client.batches] == [10, 10, 5]
        assert len(result.succeeded) == 25
        assert result.failed == {}

    def test_eleven_entries_are_two_calls(self) -> None:
        client = FakeSqs()
        _queue(client).send_batch([OutgoingMessage(f"m{i}", "b") for i in range(11)])

        assert [len(entries) for _, _, entries in client.batches] == [10, 1]

    def test_bodies_over_a_mebibyte_split_the_call(self) -> None:
        client = FakeSqs()
        big = "x" * (400 * 1024)
        _queue(client).send_batch([OutgoingMessage(f"m{i}", big) for i in range(3)])

        assert [len(entries) for _, _, entries in client.batches] == [2, 1]

    def test_a_partial_failure_returns_only_the_failed_ids_with_their_code(self) -> None:
        client = FakeSqs(refuse=frozenset({"m3", "m12"}))
        result = _queue(client).change_visibility_batch(
            [(record, Countdown(1)) for record in _records(15)]
        )

        assert result.failed == {"m3": "Throttled", "m12": "Throttled"}
        assert set(result.succeeded) == {f"m{i}" for i in range(15)} - {"m3", "m12"}
        assert result.refused == ["m3", "m12"]

    def test_a_call_that_raises_fails_its_entries_and_never_raises(self) -> None:
        error = type("Denied", (Exception,), {"response": {"Error": {"Code": "AccessDenied"}}})()
        client = FakeSqs(raises=error)
        result = _queue(client).send_batch([OutgoingMessage(f"m{i}", "b") for i in range(12)])

        assert result.succeeded == ()
        assert set(result.failed.values()) == {"AccessDenied"}
        assert len(result.failed) == 12
        assert result.refused == []

    def test_a_visibility_change_names_each_receipt_handle_and_delay(self) -> None:
        client = FakeSqs()
        _queue(client).change_visibility_batch([(SQSRecord("m1", "h1", "b"), Countdown(7))])

        assert client.batches == [
            (
                "change_message_visibility_batch",
                _SOURCE,
                [{"Id": "m1", "ReceiptHandle": "h1", "VisibilityTimeout": 7}],
            )
        ]

    def test_the_queue_has_no_way_to_delete_a_message(self) -> None:
        assert [name for name in dir(SQSQueue) if "delete" in name.lower()] == []


class TestAbandon:
    def test_an_abandonment_goes_to_the_dead_letter_queue_with_its_reason_and_attributes(
        self,
    ) -> None:
        client = FakeSqs({_SOURCE: _POLICY})
        owner = {"DataType": "String", "StringValue": "acme"}
        record = SQSRecord("m1", "h1", "the-body", attributes={"owner": owner})

        _primed(client).abandon_batch([(record, "bad payload")])

        ((_, url, (entry,)),) = client.batches
        assert url == _DEAD
        assert entry["MessageBody"] == "the-body"
        assert entry["MessageAttributes"] == {
            "owner": owner,
            ABANDONMENT_REASON_ATTRIBUTE: {"DataType": "String", "StringValue": "bad payload"},
        }
        assert "MessageGroupId" not in entry

    def test_a_long_reason_is_cut(self) -> None:
        client = FakeSqs({_SOURCE: _POLICY})

        _primed(client).abandon_batch([(SQSRecord("m1", "h1", "b"), "r" * 1000)])

        reason = client.batches[0][2][0]["MessageAttributes"][ABANDONMENT_REASON_ATTRIBUTE]
        assert reason["StringValue"] == "r" * REASON_MAX_CHARS

    def test_a_fifo_dead_letter_queue_gets_the_group_id_and_a_new_deduplication_id(self) -> None:
        client = FakeSqs({_SOURCE: _FIFO_POLICY})
        record = SQSRecord("m1", "h1", "b", group_id="group-7")

        _primed(client).abandon_batch(
            [(record, "no"), (SQSRecord("m2", "h2", "b", "group-7"), "no")]
        )
        _primed(client).abandon_batch([(record, "no")])

        first, second, third = (entry for _, _, entries in client.batches for entry in entries)
        assert client.batches[0][1] == _FIFO_DEAD
        assert first["MessageGroupId"] == second["MessageGroupId"] == "group-7"
        assert len({first["MessageDeduplicationId"], second["MessageDeduplicationId"]}) == 2
        assert third["MessageDeduplicationId"] != first["MessageDeduplicationId"]
        assert "m1" not in first["MessageDeduplicationId"]

    def test_the_dead_letter_queue_is_read_once_for_many_abandonments(self) -> None:
        client = FakeSqs({_SOURCE: _POLICY})
        queue = _primed(client)

        for _ in range(5):
            queue.abandon_batch([(record, "no") for record in _records(12)])

        assert client.calls["get_queue_attributes"] == 1
        assert client.calls["get_queue_url"] == 1
        assert queue.dead_letter().max_receive_count == 4

    def test_a_dead_letter_queue_without_a_policy_names_the_queue_and_both_options(self) -> None:
        queue = _queue(FakeSqs())

        with pytest.raises(SQSQueueConfigError) as raised:
            queue.read_dead_letter(FakeSqs())

        message = str(raised.value)
        assert "'jobs'" in message
        assert "RedrivePolicy" in message
        assert "abandoned: discard" in message

    def test_a_dead_letter_queue_not_read_at_start_up_is_never_read_lazily(self) -> None:
        client = FakeSqs({_SOURCE: _POLICY})

        queue = _queue(client)
        record = SQSRecord("m1", "h1", "b")
        with pytest.raises(SQSQueueConfigError, match="'jobs'.*at start-up"):
            queue.abandon_batch([(record, "no")])

        assert client.metadata_calls == 0

    def test_a_discard_queue_has_no_dead_letter_queue_to_abandon_to(self) -> None:
        client = FakeSqs({_SOURCE: _POLICY})

        queue = _queue(client, abandoned=AbandonedMessage.DISCARD)
        record = SQSRecord("m1", "h1", "b")
        with pytest.raises(SQSQueueConfigError, match="abandoned: discard"):
            queue.abandon_batch([(record, "no")])

        assert client.metadata_calls == 0


class TestPostpone:
    def test_a_postponement_resends_body_and_attributes_with_the_delay_and_one_more(self) -> None:
        client = FakeSqs()
        owner = {"DataType": "String", "StringValue": "acme"}
        record = SQSRecord("m1", "h1", "the-body", attributes={"owner": owner})

        _queue(client).postpone_batch([(record, Countdown(30))])

        ((_, url, (entry,)),) = client.batches
        assert url == _SOURCE
        assert entry["MessageBody"] == "the-body"
        assert entry["DelaySeconds"] == 30
        assert entry["MessageAttributes"] == {
            "owner": owner,
            POSTPONEMENTS_ATTRIBUTE: {"DataType": "Number", "StringValue": "1"},
        }

    def test_each_postponement_counts_on_from_the_message_attribute(self) -> None:
        client = FakeSqs()
        counted = {POSTPONEMENTS_ATTRIBUTE: {"DataType": "Number", "StringValue": "4"}}
        record = SQSRecord("m1", "h1", "b", attributes=counted, postponements=4)

        _queue(client).postpone_batch([(record, Countdown(0))])

        entry = client.batches[0][2][0]
        assert entry["MessageAttributes"][POSTPONEMENTS_ATTRIBUTE]["StringValue"] == "5"
        assert "DelaySeconds" not in entry

    def test_a_fifo_queue_refuses_a_postponement(self) -> None:
        client = FakeSqs()

        queue = _queue(client, url=queue_url("jobs.fifo"))
        record = SQSRecord("m1", "h1", "b")
        delay = Countdown(1)
        with pytest.raises(SQSDispatchError, match="FIFO"):
            queue.postpone_batch([(record, delay)])

        assert client.batches == []


class TestRecord:
    def test_a_lambda_record_reads_into_the_api_shape(self) -> None:
        event = {
            "messageId": "m1",
            "receiptHandle": "h1",
            "body": "b",
            "attributes": {"MessageGroupId": "g"},
            "messageAttributes": {
                POSTPONEMENTS_ATTRIBUTE: {"stringValue": "2", "dataType": "Number"},
                "blob": {"binaryValue": "AQI=", "dataType": "Binary"},
            },
        }

        record = SQSRecord.from_event(event)

        assert (record.group_id, record.postponements) == ("g", 2)
        assert record.attributes["blob"] == {"DataType": "Binary", "BinaryValue": b"\x01\x02"}


class TestQueues:
    @pytest.fixture
    def queues(self) -> SQSQueues:
        return SQSQueues(FakeSqs(), {"jobs": QueueConfig(url=_SOURCE)})

    def test_an_unmapped_name_is_refused(self, queues: SQSQueues) -> None:
        with pytest.raises(SQSDispatchError, match="maps no URL for queue 'missing'"):
            queues.named("missing")

    def test_finding_a_queue_calls_nothing(self) -> None:
        client = FakeSqs()

        SQSQueues(client, {"jobs": QueueConfig(url=_SOURCE)}).named("jobs")

        assert client.calls == {}


class TestQueueArn:
    @pytest.mark.parametrize(
        ("url", "arn", "matches"),
        [
            (_SOURCE, f"arn:aws:sqs:{OTHER_REGION}:{ACCOUNT}:jobs", True),
            (queue_url("orders.fifo"), f"arn:aws:sqs:{OTHER_REGION}:{ACCOUNT}:orders.fifo", True),
            (_SOURCE, f"arn:aws:sqs:{OTHER_REGION}:{ACCOUNT}:unknown", False),
            (_SOURCE, f"arn:aws:sqs:{OTHER_REGION}:111111111111:jobs", False),
            (_SOURCE, f"arn:aws:sqs:us-east-1:{ACCOUNT}:jobs", False),
            (
                f"http://localhost:4566/{ACCOUNT}/jobs",
                f"arn:aws:sqs:us-east-1:{ACCOUNT}:jobs",
                True,
            ),
            (_SOURCE, "not-an-arn", False),
            (_SOURCE, "", False),
        ],
        ids=[
            "same-queue",
            "fifo",
            "other-name",
            "other-account",
            "other-region",
            "url-without-region",
            "not-an-arn",
            "empty",
        ],
    )
    def test_an_event_source_arn_names_the_queue_by_region_account_and_name(
        self, url: str, arn: str, matches: bool
    ) -> None:
        assert _queue(FakeSqs(), url=url).is_at(arn) is matches


class TestConfig:
    def test_a_queue_is_a_url_and_dead_letter_by_default(self) -> None:
        config = SQSConfig.load(
            ConfigContext.from_dict(
                {
                    "sqs": {
                        "queues": {
                            "jobs": {"url": _SOURCE},
                            "mail": {"url": _DEAD, "abandoned": "discard"},
                        }
                    }
                }
            )
        )

        assert config.queues == {
            "jobs": QueueConfig(url=_SOURCE, abandoned=AbandonedMessage.DEAD_LETTER),
            "mail": QueueConfig(url=_DEAD, abandoned=AbandonedMessage.DISCARD),
        }

    def test_a_queue_written_as_a_bare_url_is_refused_naming_the_mapping(self) -> None:
        with pytest.raises(ConfigError) as raised:
            SQSConfig.load(ConfigContext.from_dict({"sqs": {"queues": {"jobs": _SOURCE}}}))

        assert str(raised.value) == (
            f"sqs.queues.jobs is a URL; write it as a mapping: "
            f"{{url: {_SOURCE}, abandoned: dead_letter|discard}}"
        )

    @pytest.mark.parametrize(
        "queues", [f"https://sqs.{OTHER_REGION}.amazonaws.com/1/q", ["a", "b"]]
    )
    def test_queues_that_are_no_mapping_are_refused_naming_the_expected_shape(
        self, queues: Any
    ) -> None:
        with pytest.raises(ConfigError, match=r"sqs\.queues must be a mapping of queue name to"):
            SQSConfig.load(ConfigContext.from_dict({"sqs": {"queues": queues}}))

    def test_an_unknown_abandoned_option_is_refused(self) -> None:
        document = {"sqs": {"queues": {"jobs": {"url": _SOURCE, "abandoned": "bin"}}}}

        with pytest.raises(ConfigError, match="abandoned"):
            SQSConfig.load(ConfigContext.from_dict(document))


class TestDeclaredQueues:
    @staticmethod
    def _declared(queue: dict[str, Any], **defaults: int) -> QueueConfig:
        sqs = {"queues": {"jobs": {"url": _SOURCE, **queue}}, "queue_defaults": defaults}
        return QueueConfig.declared_in(ConfigContext.from_dict({"sqs": sqs}))["jobs"]

    def test_a_queue_with_a_url_alone_leaves_every_attribute_to_the_deployment(self) -> None:
        queue = self._declared({})

        assert (
            queue.visibility_timeout_s,
            queue.message_retention_s,
            queue.max_receive_count,
            queue.dead_letter_retention_s,
        ) == (None, None, None, None)

    def test_an_undeclared_attribute_takes_the_default_and_a_declared_one_wins(self) -> None:
        queue = self._declared(
            {"max_receive_count": 5}, max_receive_count=3, message_retention_s=345600
        )

        assert (queue.max_receive_count, queue.message_retention_s) == (5, 345600)

    def test_a_discard_queue_takes_no_dead_letter_default(self) -> None:
        queue = self._declared(
            {"abandoned": "discard"},
            max_receive_count=3,
            dead_letter_retention_s=1209600,
            message_retention_s=345600,
        )

        assert (queue.max_receive_count, queue.dead_letter_retention_s) == (None, None)
        assert queue.message_retention_s == 345600

    @pytest.mark.parametrize(
        ("key", "value"), [("max_receive_count", 3), ("dead_letter_retention_s", 1209600)]
    )
    def test_a_dead_letter_attribute_on_a_discard_queue_is_refused_naming_it(
        self, key: str, value: int
    ) -> None:
        with pytest.raises(
            ConfigError,
            match=rf"sqs\.queues\.jobs\.{key} applies to an abandoned: dead_letter queue only",
        ):
            self._declared({"abandoned": "discard", key: value})

    @pytest.mark.parametrize(
        ("queue", "defaults", "outcome"),
        [
            (
                {
                    "url": _SOURCE + ".fifo",
                    "message_retention_s": 345600,
                    "dead_letter_retention_s": 345600,
                },
                {},
                nullcontext(),
            ),
            (
                {"url": _SOURCE + ".fifo", "dead_letter_retention_s": 86400},
                {"message_retention_s": 345600},
                nullcontext(),
            ),
            ({"message_retention_s": 345600, "dead_letter_retention_s": 345600}, {}, nullcontext()),
            (
                {"dead_letter_retention_s": 86400},
                {"message_retention_s": 345600},
                pytest.raises(
                    ConfigError,
                    match=r"sqs\.queues\.jobs\.dead_letter_retention_s \(86400\) is under "
                    r"message_retention_s \(345600\): on a standard queue a dead-lettered message "
                    "keeps its age, and one older than the dead-letter retention "
                    "expires on arrival",
                ),
            ),
        ],
        ids=["fifo-equal", "fifo-under", "standard-equal", "standard-under"],
    )
    def test_dead_letter_retention_accounts_for_queue_type(
        self, queue: dict[str, Any], defaults: dict[str, int], outcome: AbstractContextManager[Any]
    ) -> None:
        with outcome:
            self._declared(queue, **defaults)

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            pytest.param("visibility_timeout_s", -1, id="visibility-low"),
            pytest.param("visibility_timeout_s", 43201, id="visibility-high"),
            pytest.param("message_retention_s", 59, id="retention-low"),
            pytest.param("message_retention_s", 1209601, id="retention-high"),
            pytest.param("max_receive_count", 0, id="receives-low"),
            pytest.param("max_receive_count", 1001, id="receives-high"),
            pytest.param("dead_letter_retention_s", 59, id="dlq-retention-low"),
            pytest.param("dead_letter_retention_s", 1209601, id="dlq-retention-high"),
        ],
    )
    def test_an_out_of_range_attribute_is_refused(self, key: str, value: int) -> None:
        with pytest.raises(ConfigError, match=key):
            self._declared({key: value})

    def test_the_sqs_section_and_the_written_queues_agree(self) -> None:
        sqs = {
            "queue_defaults": {"message_retention_s": 345600, "max_receive_count": 3},
            "queues": {
                "jobs": {"url": _SOURCE, "visibility_timeout_s": 60},
                "mail": {"url": _DEAD, "abandoned": "discard"},
            },
        }
        config = ConfigContext.from_dict({"sqs": sqs})

        expected = {
            "jobs": make(
                QueueConfig,
                url=_SOURCE,
                visibility_timeout_s=60,
                message_retention_s=345600,
                max_receive_count=3,
            ),
            "mail": make(
                QueueConfig,
                url=_DEAD,
                abandoned=AbandonedMessage.DISCARD,
                message_retention_s=345600,
            ),
        }

        assert (SQSConfig.load(config).queues, QueueConfig.declared_in(config)) == (
            expected,
            expected,
        )


class TestAttemptLimit:
    @staticmethod
    def _settings(**jobs: dict[str, Any]) -> JobSettings:
        return JobSettings.from_config(
            ConfigContext.from_dict({"jobs": jobs}), [EmailJob, ReportJob]
        )

    def test_a_dead_letter_queue_limits_attempts_to_its_max_receive_count(self) -> None:
        settings = self._settings()
        queue = _primed(FakeSqs({_SOURCE: _POLICY}))

        retries = queue.retries_for([EmailJob], lambda job: settings.options_for(job).retry)

        assert retries[EmailJob].policy.max_attempts == 4
        assert retries[EmailJob].sources["max_attempts"] is RetrySource.REDRIVE

    def test_declaring_max_attempts_for_a_job_on_a_dead_letter_queue_is_refused(self) -> None:
        settings = self._settings(EmailJob={"retry": {"max_attempts": 5}})
        queue = _primed(FakeSqs({_SOURCE: _POLICY}))

        with pytest.raises(ConfigError) as raised:
            queue.retries_for([ReportJob, EmailJob], lambda job: settings.options_for(job).retry)

        message = str(raised.value)
        assert "EmailJob declares jobs.<Job>.retry.max_attempts" in message
        assert "maxReceiveCount (4)" in message
        assert "abandoned: discard" in message

    def test_the_defaults_layer_does_not_apply_to_a_dead_letter_queue(self) -> None:
        settings = self._settings(defaults={"retry": {"max_attempts": 2}})
        queue = _primed(FakeSqs({_SOURCE: _POLICY}))

        retries = queue.retries_for([EmailJob], lambda job: settings.options_for(job).retry)

        assert retries[EmailJob].policy.max_attempts == 4

    @pytest.mark.parametrize(("declared", "expected"), [(None, 3), (5, 5)])
    def test_a_discard_queue_uses_max_attempts_and_asks_sqs_nothing(
        self, declared: int | None, expected: int
    ) -> None:
        retry = {} if declared is None else {"retry": {"max_attempts": declared}}
        settings = self._settings(EmailJob=retry)
        client = FakeSqs({_SOURCE: _POLICY})
        queue = _queue(client, abandoned=AbandonedMessage.DISCARD)

        retries = queue.retries_for([EmailJob], lambda job: settings.options_for(job).retry)

        assert retries[EmailJob].policy.max_attempts == expected
        assert client.metadata_calls == 0

    def test_a_dead_letter_queue_without_a_policy_is_refused(self) -> None:
        settings = self._settings()

        with pytest.raises(SQSQueueConfigError, match="RedrivePolicy"):
            _primed(FakeSqs()).retries_for([EmailJob], lambda job: settings.options_for(job).retry)


class TestWire:
    def test_a_request_carries_every_field_the_message_sets(self) -> None:
        message = OutgoingMessage(
            "m1",
            "b",
            delay=Countdown(5),
            group_id="g",
            dedup_id="d",
            attributes={"k": {"DataType": "String", "StringValue": "v"}},
        )

        assert message.request() == {
            "MessageBody": "b",
            "DelaySeconds": 5,
            "MessageGroupId": "g",
            "MessageDeduplicationId": "d",
            "MessageAttributes": {"k": {"DataType": "String", "StringValue": "v"}},
        }


class TestSQSRecordFromEvent:
    def test_a_record_reads_its_receive_count_queue_and_fifo_marker(self) -> None:
        raw = {
            "messageId": "m",
            "receiptHandle": "h",
            "body": "b",
            "attributes": {"ApproximateReceiveCount": "3"},
            "eventSourceARN": f"arn:aws:sqs:{OTHER_REGION}:{ACCOUNT}:orders.fifo",
        }

        record = SQSRecord.from_event(raw)

        assert (record.receive_count, record.is_fifo, record.is_settleable) == (3, True, True)

    @pytest.mark.parametrize(
        ("changes", "reason"),
        [
            ({"attributes": {"ApproximateReceiveCount": "x"}}, "ApproximateReceiveCount"),
            ({"attributes": {"ApproximateReceiveCount": "0"}}, "ApproximateReceiveCount"),
            ({"attributes": {"ApproximateReceiveCount": None}}, "ApproximateReceiveCount"),
            (
                {
                    "messageAttributes": {
                        POSTPONEMENTS_ATTRIBUTE: {"stringValue": "x", "dataType": "N"}
                    }
                },
                POSTPONEMENTS_ATTRIBUTE,
            ),
            (
                {
                    "messageAttributes": {
                        POSTPONEMENTS_ATTRIBUTE: {"stringValue": "-1", "dataType": "N"}
                    }
                },
                "non-negative integer",
            ),
            ({"messageAttributes": {POSTPONEMENTS_ATTRIBUTE: {"stringValue": "1"}}}, "attributes"),
            ({"messageAttributes": {"a": None}}, "attributes"),
            ({"attributes": ["not", "a", "mapping"]}, "attributes"),
        ],
    )
    def test_a_record_with_counts_it_cannot_read_says_why(
        self, changes: dict[str, Any], reason: str
    ) -> None:
        raw = {"messageId": "m", "receiptHandle": "h", "body": "b", **changes}

        record = SQSRecord.from_event(raw)

        assert not record.is_readable
        assert reason in str(record.unreadable_reason)
        assert record.is_settleable

    def test_a_record_with_readable_counts_is_readable(self) -> None:
        raw = {"messageId": "m", "receiptHandle": "h", "body": "b", "messageAttributes": None}

        assert SQSRecord.from_event(raw).is_readable

    @pytest.mark.parametrize("raw", ["bad", {"body": "{"}, {"messageId": "m", "body": "b"}])
    def test_a_record_that_lacks_what_settlement_needs_is_not_settleable(self, raw: Any) -> None:
        assert SQSRecord.from_event(raw).is_settleable is False

    def test_an_unreadable_record_has_an_empty_id(self) -> None:
        assert SQSRecord.from_event("bad").message_id == ""

    def test_a_standard_queue_record_is_not_fifo(self) -> None:
        assert SQSRecord.from_event({"eventSourceARN": "arn:aws:sqs:r:1:orders"}).is_fifo is False


class TestUnknownJobPolicy:
    def test_a_discard_queue_gives_the_loom_default(self) -> None:
        queue = _queue(FakeSqs(), abandoned=AbandonedMessage.DISCARD)

        assert queue.unknown_job_policy() == DEFAULT_RETRY

    def test_a_dead_letter_queue_limits_attempts_as_its_policy_does(self) -> None:
        queue = _primed(FakeSqs({_SOURCE: _POLICY}))

        assert queue.unknown_job_policy().max_attempts == 4
