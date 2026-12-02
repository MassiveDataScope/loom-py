"""Transport-neutral job wire fields and execution context."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from typing import Any

import msgspec

from loom.core.errors import MalformedJobMessage
from loom.core.errors.summary import ErrorSummary
from loom.core.identity import Delegation, Identity, reset_identity, set_identity
from loom.core.job.job import Job
from loom.core.model.redaction import mask_structure
from loom.core.model.struct import LoomFrozenStruct
from loom.core.tracing import active_trace_id

TASK_JOB_PREFIX = "loom.job"
"""Public prefix for fully qualified job names on the wire."""


class JobEnvelope(LoomFrozenStruct, frozen=True, kw_only=True):
    """Public JSON wire contract: ``job``, ``payload``, ``params``, ``trace_id``, ``identity``.

    ``job`` accepts a bare job qualname or ``loom.job.<qualname>``.
    ``task_id`` is optional.
    ``payload`` may be null; consumers treat it as an empty mapping.
    ``identity`` carries the deadline of the caller's delegation under
    ``until`` (a Unix time); the worker gives a caller without one a
    delegation from its own clock. ``task_id`` is the id of the message the
    transport assigned, for a transport that cannot read it from the message
    itself; it is absent from a message that was never sent. Its repr masks
    secret-named entries of ``payload``, ``params`` and ``identity``.
    """

    job: str
    payload: dict[str, Any] | None = msgspec.field(default_factory=dict)
    params: dict[str, Any] | None = None
    trace_id: str | None = None
    identity: dict[str, Any] | None = None
    task_id: str | None = None

    @staticmethod
    def wire_name_for(job_type: type[Job[Any]]) -> str:
        """Return the transport name for *job_type*."""
        return f"{TASK_JOB_PREFIX}.{job_type.__qualname__}"

    @classmethod
    def for_job(
        cls,
        job_type: type[Job[Any]],
        *,
        delegation: Delegation,
        payload: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        trace_id: str | None = None,
        task_id: str | None = None,
    ) -> JobEnvelope:
        """Build the envelope that runs *job_type* as *delegation*."""
        return cls(
            job=cls.wire_name_for(job_type),
            payload=payload or {},
            params=params,
            trace_id=trace_id,
            identity=delegation.encoded(),
            task_id=task_id,
        )

    @classmethod
    def from_json(cls, body: str | bytes) -> JobEnvelope:
        """Decode a job message, refusing one that is not this envelope.

        Raises:
            MalformedJobMessage: *body* is not JSON for this envelope.
        """
        try:
            return msgspec.json.decode(body, type=cls)
        except (msgspec.DecodeError, msgspec.ValidationError, TypeError) as exc:
            raise MalformedJobMessage(ErrorSummary.of(exc).describe()) from exc

    def encode(self) -> bytes:
        """Return this envelope as JSON bytes."""
        return msgspec.json.encode(self)

    def act_as_caller(self) -> AbstractContextManager[Identity | None]:
        """Act as the caller this message carries, restoring the context after.

        The worker acts as the caller the message carries, and as no one when it
        carries none (an unreadable identity included): never as whatever the
        worker's context held. It resumes the delegation the caller carries; a
        caller with none gets ``now + identity.max_delegation_seconds``, and an
        unreadable deadline has expired, so the job's execution is refused.
        """
        return resumed_delegation(Delegation.decoded(self.identity), self.trace_id)

    @property
    def job_name(self) -> str:
        """Return the unprefixed job qualname."""
        return self.job.removeprefix(f"{TASK_JOB_PREFIX}.")

    def __repr__(self) -> str:
        """Return the fields, with secret-named entries shown as ``***``."""
        shown = ", ".join(
            f"{name}={mask_structure(getattr(self, name))!r}" for name in self.__struct_fields__
        )
        return f"JobEnvelope({shown})"


@contextmanager
def resumed_delegation(delegation: Delegation, trace_id: str | None) -> Iterator[Identity | None]:
    """Act as *delegation*'s caller until its deadline, in *trace_id*, restoring both after.

    Yields that caller. What every consumer of a job does before running it: the
    caller and the trace are the dispatch's, never what the consumer's context
    held. No caller acts as no one; no trace leaves the context's trace untouched.
    """
    token = set_identity(delegation.caller, until=delegation.until)
    try:
        with active_trace_id(trace_id or None):
            yield delegation.caller
    finally:
        reset_identity(token)
