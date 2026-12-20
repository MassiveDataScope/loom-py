"""What is done of the run of one run key."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Self

import msgspec

from loom.core.model import LoomFrozenStruct
from loom.etl._run_attempt import RunAttempt
from loom.etl.lineage._records import RunStatus


class StepProgress(LoomFrozenStruct, frozen=True, kw_only=True):
    """How the last execution of one step ended.

    Args:
        step: Step class name, which identifies the step in its pipeline.
        status: ``SUCCESS`` or ``FAILED``.
    """

    step: str
    status: RunStatus


class RunProgress(LoomFrozenStruct, frozen=True, kw_only=True):
    """The run of one run key: which attempt works on it and which steps are done.

    Args:
        schema_version: Version of these fields.
        run_key: The unit of work this progress belongs to.
        run_id: The run, the same on every attempt.
        attempt_id: The last attempt that took the key.
        number: Position of that attempt in the run, from 1.
        launch: The launcher's name for the last execution that took the key, or
            ``None`` when it gave none.
        deadline: Until when that attempt holds the key; ``None`` once it let it go.
        completed_at: When the last step of the run ended; ``None`` while one is left.
        steps: The steps that have ended. A step that is absent is pending.
        updated_at: When this progress last changed.
        revision: The stored copy this one was read from, as its store names it, or
            ``None`` when the key had none. A store does not write it as a field.
    """

    schema_version: int = 1
    run_key: str
    run_id: str
    attempt_id: str
    number: int
    launch: str | None = None
    deadline: datetime | None
    completed_at: datetime | None = None
    steps: tuple[StepProgress, ...] = ()
    updated_at: datetime
    revision: str | None = None

    @classmethod
    def claim(
        cls,
        stored: RunProgress | None,
        run_key: str,
        *,
        now: datetime,
        lease: timedelta,
        launch: str | None = None,
        resume: bool = True,
    ) -> Self:
        """The progress of a new attempt, which holds a key that no attempt holds.

        It continues the stored run, with the steps already done, when that run has
        steps left or when it was this same *launch* that completed it. Otherwise it
        opens a new run.

        Args:
            stored: What the key has, or ``None``.
            run_key: The unit of work.
            now: When the attempt takes the key.
            lease: How long it holds it.
            launch: The launcher's name for this execution.
            resume: Whether a run with steps left is continued.
        """
        if stored is not None and stored._is_continued_by(launch, resume=resume):
            attempt, steps = stored.attempt.next_attempt(), stored.steps
        else:
            attempt, steps = RunAttempt.first(run_key=run_key), ()
        return cls(
            run_key=run_key,
            run_id=attempt.run_id,
            attempt_id=attempt.attempt_id,
            number=attempt.number,
            launch=launch,
            deadline=now + lease,
            steps=steps,
            updated_at=now,
            revision=None if stored is None else stored.revision,
        )

    def _is_continued_by(self, launch: str | None, *, resume: bool) -> bool:
        if self.completed_at is None:
            return resume
        return launch is not None and launch == self.launch

    def is_held(self, now: datetime) -> bool:
        """Whether an attempt holds the key at *now*."""
        return self.deadline is not None and now < self.deadline

    @property
    def attempt(self) -> RunAttempt:
        """The last attempt that took the key."""
        return RunAttempt(
            run_id=self.run_id,
            attempt_id=self.attempt_id,
            number=self.number,
            run_key=self.run_key,
        )

    @property
    def completed_steps(self) -> frozenset[str]:
        """Names of the steps that succeeded, which the next attempt skips."""
        return frozenset(step.step for step in self.steps if step.status == RunStatus.SUCCESS)

    def with_step(self, step: str, status: RunStatus, *, now: datetime, lease: timedelta) -> Self:
        """This progress with a step that ended at *now*, and the key held for another *lease*.

        Args:
            step: Step class name. Its earlier result, if any, is replaced.
            status: ``SUCCESS`` or ``FAILED``.
            now: When the step ended.
            lease: How long the key is held from *now*.
        """
        ended = StepProgress(step=step, status=status)
        others = (known for known in self.steps if known.step != step)
        return msgspec.structs.replace(
            self, steps=(*others, ended), deadline=now + lease, updated_at=now
        )

    def with_deadline(self, now: datetime, lease: timedelta) -> Self:
        """This progress with the key held for another *lease* from *now*."""
        return msgspec.structs.replace(self, deadline=now + lease, updated_at=now)

    def with_completion(self, now: datetime) -> Self:
        """This progress with no step of the run left."""
        return msgspec.structs.replace(self, completed_at=self.completed_at or now, updated_at=now)

    def with_release(self, now: datetime) -> Self:
        """This progress with the key free."""
        return msgspec.structs.replace(self, deadline=None, updated_at=now)

    def without_attempt(self, earlier: Self) -> Self:
        """The *earlier* progress, as it was before the last attempt took the key."""
        return msgspec.structs.replace(earlier, launch=self.launch, revision=self.revision)

    def with_revision(self, revision: str | None) -> Self:
        """This progress as read from the stored copy that *revision* names."""
        return msgspec.structs.replace(self, revision=revision)


__all__ = ["RunProgress", "StepProgress"]
