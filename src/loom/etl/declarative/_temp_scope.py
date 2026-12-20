"""Temp lifetime scope declaration."""

from __future__ import annotations

from enum import StrEnum


class TempScope(StrEnum):
    """Lifetime scope of a temp (intermediate) result.

    Declared on :class:`~loom.etl.declarative.target.IntoTemp`. Each scope is named after the
    identifier of :class:`~loom.etl.runner.RunAttempt` its results live with.

    Values:

    * ``ATTEMPT`` — Deleted when the attempt ends, whether it succeeds or
                    fails.  The default.

    * ``RUN_KEY`` — Survives a failed attempt, so that the next attempt with
                    the same ``run_key`` reuses it.  Deleted when an attempt
                    with that key succeeds.  For a run abandoned after a
                    failure, call :meth:`~loom.etl.runner.ETLRunner.cleanup_run_key`.

    Example::

        target = IntoTemp("normalized_orders", scope=TempScope.RUN_KEY)
    """

    ATTEMPT = "attempt"
    RUN_KEY = "run_key"

    @property
    def outlives_failure(self) -> bool:
        """Whether the next attempt still finds the result, which takes a run key."""
        return self is TempScope.RUN_KEY
