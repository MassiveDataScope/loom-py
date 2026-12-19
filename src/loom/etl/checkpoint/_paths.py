"""Folder layout of the checkpoints under their root."""

from __future__ import annotations

import re
from dataclasses import dataclass

from loom.core.errors import InvalidValue
from loom.etl._run_attempt import RunAttempt
from loom.etl._uri import join_uri
from loom.etl.declarative._checkpoint_scope import CheckpointScope

_FOLDER_NAME = re.compile(r"[a-z0-9_-][a-z0-9._-]*")


@dataclass(frozen=True, slots=True)
class CheckpointRoot:
    """The root the checkpoints are stored under.

    Args:
        uri: Cloud URI or local path of the root.
    """

    uri: str

    def folders(self, attempt: RunAttempt) -> dict[CheckpointScope, str]:
        """The folder of each scope *attempt* can use, its own first.

        Raises:
            InvalidValue: When an id of *attempt* cannot name a folder.
        """
        folders = {CheckpointScope.ATTEMPT: self._child("attempts", attempt.attempt_id)}
        if attempt.run_key is not None:
            folders[CheckpointScope.RUN_KEY] = self.run_key(attempt.run_key)
        return folders

    def folder(self, scope: CheckpointScope, attempt: RunAttempt) -> str:
        """The folder *attempt* keeps its checkpoints of *scope* in.

        Raises:
            InvalidValue: When *attempt* has no id for *scope*, such as ``RUN_KEY``
                without a run key, or the id cannot name a folder.
        """
        folder = self.folders(attempt).get(scope)
        if folder is None:
            raise InvalidValue(
                f"CheckpointScope.{scope.name} needs an id that this attempt does not have. "
                "For a run key, pass attempt=RunAttempt.first(run_key=...) to ETLRunner.run()."
            )
        return folder

    def run_key(self, run_key: str) -> str:
        """The folder shared by every attempt of *run_key*.

        Raises:
            InvalidValue: When *run_key* cannot name a folder.
        """
        return self._child("run-keys", run_key)

    def _child(self, parent: str, name: str) -> str:
        """The folder *name* of *parent*, refusing a name that could open another folder.

        Only plain characters are accepted: a store may read others as a path, a
        chain of URLs or a pattern, and delete the folders of other runs. Upper case
        is refused because some disks keep ``Sales`` and ``sales`` in one folder.
        """
        if not _FOLDER_NAME.fullmatch(name):
            raise InvalidValue(
                f"{name!r} cannot name a checkpoint folder: use lower-case ASCII letters, "
                "digits, '-', '_' and '.', and do not start with '.'."
            )
        return join_uri(self.uri, parent, name)
