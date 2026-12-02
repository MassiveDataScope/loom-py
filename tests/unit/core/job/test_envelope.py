"""Job wire contract and shared failure metadata."""

from __future__ import annotations

import msgspec
import pytest

from loom.core.errors import MalformedJobMessage, PostCommitError, UnknownJob
from loom.core.identity import NO_DELEGATION, Delegation, Identity
from loom.core.job.envelope import JobEnvelope
from loom.core.job.event import JobKey
from loom.core.job.job import Job
from loom.core.job.outcome import failure_log_fields
from loom.testing import make


class _AnyJob(Job[None]):
    def execute(self) -> None:
        return None


_CALLER = make(
    Identity,
    subject="ada",
    roles=("reader",),
    attributes={"tenant": "acme"},
    mechanism="jwt",
)
WIRE = (
    b'{"job":"loom.job._AnyJob","payload":{"to":"ada"},"params":{"limit":3},'
    b'"trace_id":"trace-1","identity":{"subject":"ada","roles":["reader"],'
    b'"attributes":{"tenant":"acme"},"mechanism":"jwt","until":1700000000.0},'
    b'"task_id":"task-1"}'
)


class TestJobEnvelopeWireForm:
    def test_an_envelope_encodes_to_the_pinned_bytes(self) -> None:
        body = JobEnvelope.for_job(
            _AnyJob,
            delegation=Delegation(_CALLER, 1700000000.0),
            payload={"to": "ada"},
            params={"limit": 3},
            trace_id="trace-1",
            task_id="task-1",
        ).encode()

        assert body == WIRE

    def test_the_pinned_bytes_decode_to_the_envelope(self) -> None:
        assert JobEnvelope.from_json(WIRE) == make(
            JobEnvelope,
            job="loom.job._AnyJob",
            payload={"to": "ada"},
            params={"limit": 3},
            trace_id="trace-1",
            identity={
                "subject": "ada",
                "roles": ["reader"],
                "attributes": {"tenant": "acme"},
                "mechanism": "jwt",
                "until": 1700000000.0,
            },
            task_id="task-1",
        )


class TestJobEnvelope:
    @pytest.mark.parametrize("job", ["Task", "loom.job.Task"], ids=["bare", "prefixed"])
    def test_job_name_strips_only_wire_prefix(self, job: str) -> None:
        assert make(JobEnvelope, job=job).job_name == "Task"

    def test_wire_name_for(self) -> None:
        assert JobEnvelope.wire_name_for(_AnyJob) == f"loom.job.{_AnyJob.__qualname__}"

    @pytest.mark.parametrize(
        "body",
        ["{", "null", "[]", '{"job": 3}'],
        ids=["truncated", "null", "array", "job-not-string"],
    )
    def test_decoder_raises_typed_error(self, body: str) -> None:
        with pytest.raises(MalformedJobMessage):
            JobEnvelope.from_json(body)

    def test_a_malformed_message_is_not_retried(self) -> None:
        assert MalformedJobMessage("{").is_retryable is False

    def test_an_unknown_job_is_retried(self) -> None:
        assert UnknownJob("missing").is_retryable is True

    def test_post_commit_failure_log_fields(self) -> None:
        error = PostCommitError(committed=True, failures=(ValueError("failed"),))
        assert failure_log_fields(error) == {JobKey.COMMITTED: True, JobKey.FAILURES: 1}

    def test_ordinary_failure_log_fields(self) -> None:
        assert failure_log_fields(ValueError("failed")) == {}


class TestJobEnvelopeTaskId:
    def test_a_message_without_a_task_id_decodes_to_none(self) -> None:
        wire = msgspec.to_builtins(make(JobEnvelope, job="Task"))
        del wire["task_id"]

        assert JobEnvelope.from_json(msgspec.json.encode(wire)).task_id is None

    def test_a_task_id_survives_the_wire(self) -> None:
        body = JobEnvelope.for_job(_AnyJob, delegation=NO_DELEGATION, task_id="task-7").encode()
        assert JobEnvelope.from_json(body).task_id == "task-7"
