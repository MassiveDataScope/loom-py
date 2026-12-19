"""Folder layout of the checkpoints under their root."""

from __future__ import annotations

from dataclasses import dataclass

from loom.core.errors import InvalidValue
from loom.etl._run_attempt import RunAttempt
from loom.etl._uri import join_uri
from loom.etl.declarative._checkpoint_scope import CheckpointScope


@dataclass(frozen=True, slots=True)
class CheckpointRoot:
    """The root the checkpoints are stored under.

    Args:
        uri: Cloud URI or local path of the root.
    """

    uri: str

    def folder(self, scope: CheckpointScope, attempt: RunAttempt) -> str:
        """The folder *attempt* keeps its checkpoints of *scope* in.

        Raises:
            InvalidValue: When *scope* is ``RUN_KEY`` and *attempt* has no run key.
        """
        match scope:
            case CheckpointScope.ATTEMPT:
                return join_uri(self.uri, "attempts", attempt.attempt_id)
            case CheckpointScope.RUN_KEY:
                if not attempt.run_key:
                    raise InvalidValue(
                        "CheckpointScope.RUN_KEY requires a run key. "
                        "Pass attempt=RunAttempt.first(run_key=...) to ETLRunner.run()."
                    )
                return self.run_key(attempt.run_key)

    def run_key(self, run_key: str) -> str:
        """The folder shared by every attempt of *run_key*."""
        return join_uri(self.uri, "run-keys", run_key)

    def readable(self, attempt: RunAttempt) -> tuple[str, ...]:
        """The folders *attempt* reads from, its own first."""
        own = self.folder(CheckpointScope.ATTEMPT, attempt)
        return (own, self.run_key(attempt.run_key)) if attempt.run_key else (own,)
