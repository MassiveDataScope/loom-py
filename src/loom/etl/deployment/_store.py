"""Where the progress of a run is kept between its attempts."""

from __future__ import annotations

from typing import Protocol

from loom.etl.deployment._progress import RunProgress


class RunProgressStore(Protocol):
    """Keeps the progress of each run key."""

    def load(self, run_key: str) -> RunProgress | None:
        """Return the stored progress, or ``None`` when the key has none."""
        ...

    def save(self, progress: RunProgress) -> None:
        """Store *progress* under its run key."""
        ...

    def delete(self, run_key: str) -> None:
        """Remove the progress of *run_key*. Does nothing when there is none."""
        ...


__all__ = ["RunProgressStore"]
