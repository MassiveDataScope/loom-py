"""The identity of one execution of a pipeline."""

from __future__ import annotations

import dataclasses
import re
from dataclasses import dataclass
from typing import Any, ClassVar, Self

from loom.core.errors import InvalidValue
from loom.core.uuid7 import uuid7


class _RunKey(str):
    """A run key: 1 to 255 lower-case ASCII letters, digits, ``-`` and ``_``.

    A key that breaks the rule is refused, never rewritten: rewriting would
    give ``Sales`` and ``sales`` one lock and one progress.

    Attributes:
        UNSAFE: A character that cannot be part of a run key.
        MAX_LENGTH: The most characters a run key has.

    Args:
        key: The key to check.

    Raises:
        InvalidValue: When *key* is empty, longer than ``MAX_LENGTH`` or has an
            unsafe character.
    """

    __slots__ = ()

    UNSAFE: ClassVar[re.Pattern[str]] = re.compile(r"[^a-z0-9_-]")
    MAX_LENGTH: ClassVar[int] = 255

    def __new__(cls, key: str) -> Self:
        if not key or len(key) > cls.MAX_LENGTH or cls.UNSAFE.search(key):
            raise InvalidValue(
                f"run key {key!r} is refused: a run key is 1 to {cls.MAX_LENGTH} "
                "lower-case ASCII letters, digits, '-' and '_'."
            )
        return super().__new__(cls, key)


@dataclass(frozen=True, slots=True, kw_only=True)
class RunAttempt:
    """One attempt of a run: the first execution, a retry or a resume.

    A run keeps its ``run_id`` until it succeeds. Each execution of it is an
    attempt with its own ``attempt_id``.

    Attributes:
        run_id: The run, the same on every attempt.
        attempt_id: This execution, new on every attempt.
        number: Position of the attempt in its run, from 1.
        run_key: The unit of work, such as ``"sales-daily-2026-12-18"``: 1 to 255
            lower-case ASCII letters, digits, ``-`` and ``_``. ``None`` for a run
            that nothing resumes.

    Raises:
        InvalidValue: When *run_key* breaks the rule of a run key.

    Example::

        runner.run(DailySales, params, attempt=RunAttempt.first(run_key="sales-2026-12-18"))
    """

    run_id: str
    attempt_id: str
    number: int = 1
    run_key: str | None = None

    def __post_init__(self) -> None:
        if self.run_key is not None:
            _RunKey(self.run_key)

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
