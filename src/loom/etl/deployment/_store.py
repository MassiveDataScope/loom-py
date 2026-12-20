"""Where the progress of a run is kept between its attempts."""

from __future__ import annotations

from typing import Protocol

from loom.etl.deployment._progress import RunProgress


class RunProgressStore(Protocol):
    """Keeps the progress of each run key.

    A run goes on without its progress, so ``load`` and ``delete`` handle their
    own failures: an error they raise ends the run. ``save`` may raise.
    """

    def load(self, run_key: str) -> RunProgress | None:
        """Return the stored progress, or ``None`` when there is none or it cannot be read."""
        ...

    def save(self, progress: RunProgress) -> None:
        """Store *progress* under its run key."""
        ...

    def delete(self, run_key: str) -> None:
        """Remove the progress of *run_key*. Does nothing when there is none."""
        ...


class NoRunProgressStore:
    """``RunProgressStore`` that keeps nothing: every run starts from the first step."""

    def load(self, run_key: str) -> RunProgress | None:
        """Return ``None``."""
        return None

    def save(self, progress: RunProgress) -> None:
        """Do nothing."""

    def delete(self, run_key: str) -> None:
        """Do nothing."""


__all__ = ["NoRunProgressStore", "RunProgressStore"]
