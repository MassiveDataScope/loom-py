"""The git queries the index build makes on a loom-py checkout."""

from __future__ import annotations

import subprocess
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class GitCheckout:
    """A directory inside a git work tree; every query runs from it.

    Each query raises ``subprocess.CalledProcessError`` when ``path`` is not
    inside a git work tree.
    """

    path: Path

    def tracked_files(self, *pathspecs: str) -> list[str]:
        """The files in the git index under ``path`` that match ``pathspecs``, relative to it."""
        listed = self._git("ls-files", "-z", "--", *pathspecs)
        return [name for name in listed.split("\0") if name]

    def _git(self, *args: str) -> str:
        done = subprocess.run(
            ["git", *args],
            cwd=self.path,
            check=True,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        return done.stdout
