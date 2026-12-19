"""The identity of one execution of a pipeline."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from typing import Any, Self

from loom.core.uuid7 import uuid7


@dataclass(frozen=True, slots=True, kw_only=True)
class RunAttempt:
    """One attempt of a run: the first execution, a retry or a resume.

    A run keeps its ``run_id`` until it succeeds. Each execution of it is an
    attempt with its own ``attempt_id``.

    Attributes:
        run_id: The run, the same on every attempt.
        attempt_id: This execution, new on every attempt.
        number: Position of the attempt in its run, from 1.
        run_key: The unit of work, such as ``"sales-daily-2026-12-18"``. ``None``
            for a run that nothing resumes.

    Example::

        runner.run(DailySales, params, attempt=RunAttempt.first(run_key="sales-2026-12-18"))
    """

    run_id: str
    attempt_id: str
    number: int = 1
    run_key: str | None = None

    @classmethod
    def first(cls, *, run_key: str | None = None) -> Self:
        """Open a new run at its first attempt."""
        return cls(run_id=str(uuid7()), attempt_id=str(uuid7()), run_key=run_key)

    def next_attempt(self) -> Self:
        """The attempt that follows this one in the same run."""
        return dataclasses.replace(self, attempt_id=str(uuid7()), number=self.number + 1)

    @property
    def span_fields(self) -> dict[str, Any]:
        """The fields that every span of this attempt carries."""
        return {
            "run_id": self.run_id,
            "attempt_id": self.attempt_id,
            "attempt": self.number,
            "run_key": self.run_key,
        }


__all__ = ["RunAttempt"]
