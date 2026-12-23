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

    def tags(self, pattern: str) -> list[str]:
        """The tags that match the glob ``pattern``."""
        return self._git("tag", "--list", pattern).split()

    def tracked_files(self, *pathspecs: str) -> list[str]:
        """The files in the git index under ``path`` that match ``pathspecs``, relative to it."""
        listed = self._git("ls-files", "-z", "--", *pathspecs)
        return [name for name in listed.split("\0") if name]

    def file_at(self, revision: str, name: str) -> str | None:
        """The text of ``name`` (from the repository root) at ``revision``.

        Returns:
            The text, or ``None`` when ``revision`` has no such file.
        """
        found = subprocess.run(
            ["git", "cat-file", "-e", f"{revision}:{name}"], cwd=self.path, capture_output=True
        )
        if found.returncode != 0:
            return None
        return self._git("show", f"{revision}:{name}")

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
