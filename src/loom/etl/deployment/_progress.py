"""What is done of the run of one run key."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Self

import msgspec

from loom.core.model import LoomFrozenStruct
from loom.etl.lineage._records import RunStatus


class StepProgress(LoomFrozenStruct, frozen=True, kw_only=True):
    """How the last execution of one step ended.

    Args:
        step: Step class name, which identifies the step in its pipeline.
        status: ``SUCCESS`` or ``FAILED``.
        error: Error message of a failed step.
    """

    step: str
    status: RunStatus
    error: str | None = None


class RunProgress(LoomFrozenStruct, frozen=True, kw_only=True):
    """What is done of the run of one run key, for its next attempt to continue.

    Args:
        run_key: The unit of work this progress belongs to.
        steps: The steps that have ended. A step that is absent is pending.
        updated_at: When this progress last changed.
    """

    run_key: str
    steps: tuple[StepProgress, ...]
    updated_at: datetime

    @classmethod
    def not_started(cls, run_key: str) -> Self:
        """The progress of a run none of whose steps has ended."""
        return cls(run_key=run_key, steps=(), updated_at=datetime.now(tz=UTC))

    @property
    def completed_steps(self) -> frozenset[str]:
        """Names of the steps that succeeded, which the next attempt skips."""
        return frozenset(step.step for step in self.steps if step.status == RunStatus.SUCCESS)

    def with_step(self, step: str, status: RunStatus, *, error: str | None = None) -> Self:
        """This progress with the given step added, or replaced when it is already there.

        Args:
            step: Step class name.
            status: ``SUCCESS`` or ``FAILED``.
            error: Error message of a failed step.
        """
        ended = StepProgress(step=step, status=status, error=error)
        return msgspec.structs.replace(
            self,
            steps=(*(known for known in self.steps if known.step != step), ended),
            updated_at=datetime.now(tz=UTC),
        )


__all__ = ["RunProgress", "StepProgress"]
