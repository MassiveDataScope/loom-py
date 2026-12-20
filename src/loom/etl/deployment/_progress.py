"""What is done of the run of one run key."""

from __future__ import annotations

from datetime import UTC, datetime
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
    """What is done of the run of one run key, for its next attempt to continue.

    Args:
        run_key: The unit of work this progress belongs to.
        run_id: The run, the same on every attempt.
        attempt_id: The last attempt that started.
        number: Position of that attempt in the run, from 1.
        steps: The steps that have ended. A step that is absent is pending.
        updated_at: When this progress last changed.
    """

    run_key: str
    run_id: str
    attempt_id: str
    number: int
    steps: tuple[StepProgress, ...]
    updated_at: datetime

    @classmethod
    def not_started(cls, run_key: str) -> Self:
        """The progress of a new run at its first attempt."""
        attempt = RunAttempt.first(run_key=run_key)
        return cls(
            run_key=run_key,
            run_id=attempt.run_id,
            attempt_id=attempt.attempt_id,
            number=attempt.number,
            steps=(),
            updated_at=datetime.now(tz=UTC),
        )

    @property
    def attempt(self) -> RunAttempt:
        """The last attempt that started."""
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

    def with_next_attempt(self) -> Self:
        """This progress with the attempt that follows the last one, and the same steps."""
        attempt = self.attempt.next_attempt()
        return msgspec.structs.replace(
            self,
            attempt_id=attempt.attempt_id,
            number=attempt.number,
            updated_at=datetime.now(tz=UTC),
        )

    def with_step(self, step: str, status: RunStatus) -> Self:
        """This progress with the given step added, or replaced when it is already there.

        Args:
            step: Step class name.
            status: ``SUCCESS`` or ``FAILED``.
        """
        ended = StepProgress(step=step, status=status)
        return msgspec.structs.replace(
            self,
            steps=(*(known for known in self.steps if known.step != step), ended),
            updated_at=datetime.now(tz=UTC),
        )


__all__ = ["RunProgress", "StepProgress"]
