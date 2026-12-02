"""Job wire contract and shared failure metadata."""

from __future__ import annotations

import msgspec
import pytest

from loom.core.errors import MalformedJobMessage, PostCommitError, UnknownJob
from loom.core.identity import Delegation
from loom.core.job.envelope import JobEnvelope
from loom.core.job.event import JobKey
from loom.core.job.job import Job
from loom.core.job.outcome import failure_log_fields
from loom.testing import make


class _AnyJob(Job[None]):
    def execute(self) -> None:
        return None


class TestJobEnvelope:
    @pytest.mark.parametrize("job", ["Task", "loom.job.Task"])
    def test_job_name_strips_only_wire_prefix(self, job: str) -> None:
        assert make(JobEnvelope, job=job).job_name == "Task"

    def test_wire_name_for(self) -> None:
        assert JobEnvelope.wire_name_for(_AnyJob) == f"loom.job.{_AnyJob.__qualname__}"

    @pytest.mark.parametrize("body", ["{", "null", "[]", '{"job": 3}'])
    def test_decoder_raises_typed_error(self, body: str) -> None:
        with pytest.raises(MalformedJobMessage):
            JobEnvelope.from_json(body)

    @pytest.mark.parametrize(
        ("error", "is_retryable"),
        [(MalformedJobMessage("{"), False), (UnknownJob("missing"), True)],
    )
    def test_a_malformed_message_is_abandoned_and_an_unknown_job_retried(
        self, error: Exception, is_retryable: bool
    ) -> None:
        assert error.is_retryable is is_retryable  # type: ignore[attr-defined]

    def test_post_commit_failure_log_fields(self) -> None:
        error = PostCommitError(committed=True, failures=(ValueError("failed"),))
        assert failure_log_fields(error) == {JobKey.COMMITTED: True, JobKey.FAILURES: 1}

    def test_ordinary_failure_log_fields(self) -> None:
        assert failure_log_fields(ValueError("failed")) == {}

    @pytest.mark.parametrize(
        "field",
        ["payload", "params", "identity"],
        ids=["payload", "params", "identity"],
    )
    def test_repr_masks_a_secret_named_entry(self, field: str) -> None:
        envelope = make(JobEnvelope, **{field: {"password": "hunter2"}})

        assert "hunter2" not in repr(envelope)


class TestJobEnvelopeTaskId:
    def test_a_message_without_a_task_id_decodes_to_none(self) -> None:
        wire = msgspec.to_builtins(make(JobEnvelope, job="Task"))
        del wire["task_id"]

        assert JobEnvelope.from_json(msgspec.json.encode(wire)).task_id is None

    def test_a_task_id_survives_the_wire(self) -> None:
        body = JobEnvelope.for_job(
            _AnyJob, delegation=Delegation(None, None), task_id="task-7"
        ).encode()
        assert JobEnvelope.from_json(body).task_id == "task-7"
